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

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Copy;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Filter;
import io.github.bams22.outboxer.spi.RelayAdmin.Selection;
import io.github.bams22.outboxer.spi.RelayAdmin.Source;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.RelayJobs.Action;
import io.github.bams22.outboxer.spi.RelayJobs.Item;
import io.github.bams22.outboxer.spi.RelayJobs.ItemStatus;
import io.github.bams22.outboxer.spi.RelayJobs.Job;
import io.github.bams22.outboxer.spi.RelayJobs.Status;
import io.github.bams22.outboxer.storage.postgres.internal.EventRows;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Durable relay selections and their delivery outcomes. The caller must supply a short
 * READ COMMITTED transaction on the outbox data source. Mutations lock the job before
 * touching its items, including poll, acknowledgement and delivery admission.
 */
public final class PostgresRelayJobStore implements RelayJobStore {
    private final String jobs;
    private final String items;
    private final String events;
    private final RelayJobSql sql;

    PostgresRelayJobStore(ConnectionSupplier connections, PostgresStorageProperties properties) {
        var tables = new SchemaResolver(properties);
        jobs = tables.relayJobs();
        items = tables.relayJobItems();
        events = tables.events();
        sql = new RelayJobSql(connections);
    }

    @Override
    public Job prepare(Filter filter, UUID requestId, int rate) {
        if (filter.source() != Source.ARCHIVED || rate < 1) {
            throw new IllegalArgumentException("Expected an archive filter and positive rate");
        }
        // Round the exclusive bound up to the nearest database microsecond.
        var until = filter.until();
        int remainder = until.getNano() % 1000;
        var end = remainder == 0 ? until : until.plusNanos(1000 - remainder);
        var inserted =
                sql.reserve(
                        """
                        INSERT INTO %s (id, binding, requested_from, requested_until, field_path, match_value,
                                        json_value, scan_until, rate)
                        VALUES (?, ?, ?, ?, ?, ?, ?, LEAST(?,clock_timestamp()), ?)
                        ON CONFLICT DO NOTHING RETURNING *
                        """
                                .formatted(jobs),
                        PostgresRelayJobStore::readJob,
                        requestId,
                        filter.binding(),
                        filter.from().toString(),
                        until.toString(),
                        filter.path(),
                        filter.value(),
                        filter.jsonValue(),
                        end,
                        rate);
        if (inserted.isPresent()) return inserted.get();
        var original =
                sql.one(
                                "SELECT * FROM " + jobs + " WHERE id=?",
                                PostgresRelayJobStore::readJob,
                                requestId)
                        .orElseThrow(
                                () ->
                                        new Conflict(
                                                "This binding already has an active bulk"
                                                        + " operation"));
        if (!original.filter().equals(filter)) {
            throw new Conflict("This request ID belongs to another filter");
        }
        return original;
    }

    @Override
    public Job command(UUID id, long version, Action action, @Nullable Integer rate) {
        RelayJobs.validateCommand(version, action, rate, Integer.MAX_VALUE);
        var job =
                sql.reserve(
                                "SELECT * FROM " + jobs + " WHERE id=? FOR UPDATE",
                                PostgresRelayJobStore::readJob,
                                id)
                        .orElseThrow(NoSuchElementException::new);
        var current = job.status();
        if (job.version() != version) throw stale();
        var next =
                switch (action) {
                    case START -> {
                        if (current != Status.READY) throw stale();
                        yield Status.RUNNING;
                    }
                    case PAUSE -> {
                        if (current != Status.RUNNING) throw stale();
                        yield Status.PAUSED;
                    }
                    case RESUME -> {
                        if (current != Status.PAUSED) throw stale();
                        yield Status.RUNNING;
                    }
                    case RATE -> {
                        if (current != Status.PAUSED && current != Status.RUNNING) throw stale();
                        yield current;
                    }
                    case CANCEL -> {
                        if (current != Status.PREPARING
                                && current != Status.READY
                                && current != Status.RUNNING
                                && current != Status.PAUSED) throw stale();
                        yield reconcile(job).pending() ? Status.CANCELLING : Status.CANCELLED;
                    }
                };
        // The binding owns the slot. Finishing a short job and immediately starting
        // another must not restore permits already spent within the same interval.
        if (action == Action.START) {
            sql.update(
                    """
                    UPDATE %1$s j SET permit_slot=p.permit_slot, permits_used=p.permits_used
                    FROM (
                        SELECT permit_slot,permits_used FROM %1$s
                        WHERE binding COLLATE "C"=? AND finished_at IS NOT NULL AND permit_slot>=0
                        ORDER BY finished_at DESC LIMIT 1
                    ) p WHERE j.id=?
                    """
                            .formatted(jobs),
                    job.filter().binding(),
                    id);
        }
        return sql.one(
                        """
                        UPDATE %s SET status=?, rate=?, version=version+1, updated_at=clock_timestamp(),
                                      next_poll=clock_timestamp(),
                                      started_at=CASE WHEN ? THEN clock_timestamp() ELSE started_at END,
                                      finished_at=CASE WHEN ? THEN clock_timestamp() ELSE NULL END
                        WHERE id=? AND version=? RETURNING *
                        """
                                .formatted(jobs),
                        PostgresRelayJobStore::readJob,
                        next,
                        rate == null ? job.rate() : rate,
                        action == Action.START,
                        next == Status.CANCELLED,
                        id,
                        version)
                .orElseThrow(PostgresRelayJobStore::stale);
    }

    @Override
    public Job job(UUID id) {
        return sql.one("SELECT * FROM " + jobs + " WHERE id=?", PostgresRelayJobStore::readJob, id)
                .orElseThrow(NoSuchElementException::new);
    }

    @Override
    public List<Job> jobs(int limit, @Nullable Cursor after) {
        var args = new ArrayList<Object>();
        var where = page(args, "created_at", "id", after, limit);
        return sql.list(
                "SELECT * FROM " + jobs + " WHERE TRUE" + where,
                PostgresRelayJobStore::readJob,
                args.toArray());
    }

    @Override
    public List<Item> items(
            UUID jobId, int limit, @Nullable Cursor after, @Nullable ItemStatus status) {
        var args = new ArrayList<Object>();
        args.add(jobId);
        String where = " WHERE job_id=?";
        if (status != null) {
            where += " AND status=?";
            args.add(status);
        }
        where += page(args, "archived_at", "source_id", after, limit);
        var result =
                sql.list(
                        "SELECT * FROM " + items + where,
                        rs ->
                                new Item(
                                        rs.getObject("source_id", UUID.class),
                                        rs.getTimestamp("archived_at").toInstant(),
                                        rs.getObject("event_id", UUID.class),
                                        ItemStatus.valueOf(rs.getString("status"))),
                        args.toArray());
        if (result.isEmpty()) job(jobId);
        return result;
    }

    private static String page(
            List<Object> args, String time, String key, @Nullable Cursor after, int limit) {
        if (limit < 1 || limit > 101) throw new IllegalArgumentException("Expected a bounded page");
        String where = "";
        if (after != null) {
            where = " AND (" + time + ", " + key + ") < (?, ?)";
            args.add(after.time());
            args.add(after.id());
        }
        args.add(limit);
        return where + " ORDER BY " + time + " DESC, " + key + " DESC LIMIT ?";
    }

    private static Job readJob(ResultSet rs) throws SQLException {
        var filter =
                new Filter(
                        Source.ARCHIVED,
                        rs.getString("binding"),
                        Instant.parse(rs.getString("requested_from")),
                        Instant.parse(rs.getString("requested_until")),
                        rs.getString("field_path"),
                        rs.getString("match_value"),
                        rs.getBoolean("json_value"));
        return new Job(
                rs.getObject("id", UUID.class),
                filter,
                Status.valueOf(rs.getString("status")),
                rs.getInt("rate"),
                rs.getLong("version"),
                rs.getLong("inspected"),
                rs.getLong("excluded"),
                rs.getLong("selected"),
                rs.getLong("queued"),
                rs.getLong("acknowledged"),
                rs.getLong("failed"),
                rs.getLong("unknown_count"),
                rs.getLong("skipped"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant(),
                EventRows.instantOrNull(rs.getTimestamp("started_at")),
                rs.getString("error"));
    }

    private static Conflict stale() {
        return new Conflict("Relay job state changed. Reload the job before retrying.");
    }

    private static long outstanding(Job job) {
        return job.queued() - job.acknowledged() - job.failed() - job.unknown();
    }

    @Override
    public @Nullable Work poll(int maxRate) {
        if (maxRate < 1) throw new IllegalArgumentException("Expected a positive rate ceiling");
        var work =
                sql.reserve(
                                """
                                SELECT * FROM %s
                                WHERE status IN ('PREPARING','RUNNING','CANCELLING') AND next_poll <= statement_timestamp()
                                ORDER BY next_poll, id LIMIT 1 FOR UPDATE SKIP LOCKED
                                """
                                        .formatted(jobs),
                                rs -> {
                                    var cursorTime =
                                            EventRows.instantOrNull(rs.getTimestamp("cursor_at"));
                                    var cursor =
                                            cursorTime == null
                                                    ? null
                                                    : new Cursor(
                                                            cursorTime,
                                                            rs.getObject("cursor_id", UUID.class));
                                    return new Work(
                                            readJob(rs),
                                            cursor,
                                            rs.getTimestamp("scan_until").toInstant());
                                })
                        .orElse(null);
        if (work == null || work.job().status() == Status.PREPARING) return work;
        var current = work.job();
        if (current.rate() > maxRate) {
            // Commit the new control version before offering work. A later enqueue
            // rollback must leave the version used by fail() in the database.
            sql.update(
                    """
                    UPDATE %s SET rate=?, version=version+1, updated_at=clock_timestamp(),
                                  next_poll=clock_timestamp() WHERE id=?
                    """
                            .formatted(jobs),
                    maxRate,
                    current.id());
            return null;
        }
        var progress = reconcile(current);
        var job = progress.job();

        boolean cancelling = job.status() == Status.CANCELLING;
        boolean drained = job.selected() == job.queued() + job.skipped();
        if ((cancelling || drained) && !progress.pending()) {
            Status terminal = Status.COMPLETED;
            if (cancelling) terminal = job.error() == null ? Status.CANCELLED : Status.FAILED;
            sql.update(
                    """
                    UPDATE %s SET status=?, finished_at=clock_timestamp(),updated_at=clock_timestamp(),
                                  version=version+1 WHERE id=?
                    """
                            .formatted(jobs),
                    terminal,
                    job.id());
            return null;
        }
        sql.update(
                "UPDATE " + jobs + " SET next_poll=clock_timestamp()+interval '100 ms' WHERE id=?",
                job.id());
        if (cancelling || drained || job.capacity(progress.finalizing()) == 0) return null;
        return new Work(job, null, work.until(), progress.finalizing());
    }

    /**
     * @param job current counters under the job lock
     * @param finalizing confirmed copies still pending or processing in the outbox
     */
    private record Progress(Job job, int finalizing) {
        boolean pending() {
            return finalizing > 0 || outstanding(job) > 0;
        }
    }

    // The partial index confines this check to two batches, even for a million-row job.
    // A missing event without a sender confirmation is not evidence of delivery.
    private Progress reconcile(Job job) {
        if (outstanding(job) == 0 && job.acknowledged() == 0) return new Progress(job, 0);
        return sql.one(
                        """
                        WITH copies AS (
                            SELECT i.source_id, i.finalizing, e.id IS NULL AS missing,
                                   e.id IS NOT NULL AND e.status<>'DISABLED' AS active
                            FROM %2$s i LEFT JOIN %3$s e ON e.id=i.event_id
                            WHERE i.job_id=? AND (i.status='QUEUED' OR i.finalizing)
                        ), changed AS (
                            UPDATE %2$s i SET finalizing=false,
                                status=CASE WHEN c.finalizing THEN 'ACKNOWLEDGED'
                                            WHEN c.missing THEN 'UNKNOWN' ELSE 'FAILED' END
                            FROM copies c
                            WHERE i.job_id=? AND i.source_id=c.source_id AND NOT c.active
                              AND (i.status='QUEUED' OR i.finalizing)
                            RETURNING i.status
                        ), totals AS (
                            SELECT count(*) FILTER (WHERE status='FAILED') failures,
                                   count(*) FILTER (WHERE status='UNKNOWN') missing FROM changed
                        )
                        UPDATE %1$s j SET failed=failed+t.failures, unknown_count=unknown_count+t.missing,
                                updated_at=CASE WHEN t.failures+t.missing>0 THEN clock_timestamp() ELSE j.updated_at END
                        FROM totals t WHERE id=? RETURNING j.*,
                            (SELECT count(*) FROM copies WHERE finalizing AND active) AS finalizing
                        """
                                .formatted(jobs, items, events),
                        rs -> new Progress(readJob(rs), rs.getInt("finalizing")),
                        job.id(),
                        job.id(),
                        job.id())
                .orElseThrow();
    }

    @Override
    public void append(
            UUID jobId, @Nullable Cursor cursor, int inspected, List<Selection> matches) {
        int added =
                matches.isEmpty()
                        ? 0
                        : sql.update(
                                """
                                INSERT INTO %s (job_id,source_id,archived_at)
                                SELECT ?, id, ts FROM unnest(?::uuid[],?::timestamptz[]) AS source(id,ts)
                                ON CONFLICT (job_id,source_id) DO NOTHING
                                """
                                        .formatted(items),
                                jobId,
                                matches.stream().map(Selection::id).toArray(UUID[]::new),
                                matches.stream()
                                        .map(Selection::archivedAt)
                                        .toArray(Instant[]::new));
        int changed =
                sql.update(
                        """
                        UPDATE %s SET inspected=inspected+?, excluded=excluded+?, selected=selected+?,
                            cursor_at=?,cursor_id=?, next_poll=clock_timestamp(), updated_at=clock_timestamp(),
                            version=version+?,
                            status=CASE WHEN ? THEN 'PREPARING' WHEN selected+?=0 THEN 'COMPLETED' ELSE 'READY' END,
                            finished_at=CASE WHEN ? AND selected+?=0 THEN clock_timestamp() END
                        WHERE id=? AND status='PREPARING'
                        """
                                .formatted(jobs),
                        inspected,
                        inspected - added,
                        added,
                        cursor == null ? null : cursor.time(),
                        cursor == null ? null : cursor.id(),
                        cursor == null ? 1 : 0,
                        cursor != null,
                        added,
                        cursor == null,
                        added,
                        jobId);
        if (changed != 1) throw stale();
    }

    @Override
    public List<Selection> next(UUID jobId, int limit) {
        if (limit < 1) throw new IllegalArgumentException("Expected a positive limit");
        return sql.list(
                """
                SELECT source_id,archived_at FROM %s
                WHERE job_id=? AND status='SELECTED' ORDER BY archived_at, source_id LIMIT ?
                """
                        .formatted(items),
                rs ->
                        new Selection(
                                rs.getObject("source_id", UUID.class),
                                rs.getTimestamp("archived_at").toInstant()),
                jobId,
                limit);
    }

    @Override
    public void enqueued(UUID jobId, List<Copy> copies, List<UUID> skipped) {
        int count = copies.size() + skipped.size();
        var sources = new UUID[count];
        var eventsToQueue = new UUID[count];
        for (int i = 0; i < copies.size(); i++) {
            sources[i] = copies.get(i).sourceId();
            eventsToQueue[i] = copies.get(i).eventId();
        }
        for (int i = 0; i < skipped.size(); i++) sources[copies.size() + i] = skipped.get(i);
        int changed =
                sql.update(
                        """
                        UPDATE %s i SET status=CASE WHEN c.event_id IS NULL THEN 'SKIPPED' ELSE 'QUEUED' END,
                                        event_id=c.event_id
                        FROM unnest(?::uuid[],?::uuid[]) c(source_id,event_id)
                        WHERE i.job_id=? AND i.source_id=c.source_id AND i.status='SELECTED'
                        """
                                .formatted(items),
                        sources,
                        eventsToQueue,
                        jobId);
        if (changed != count) throw stale();
        int updated =
                sql.update(
                        """
                        UPDATE %s SET queued=queued+?, skipped=skipped+?, updated_at=clock_timestamp()
                        WHERE id=? AND status='RUNNING'
                        """
                                .formatted(jobs),
                        copies.size(),
                        skipped.size(),
                        jobId);
        if (updated != 1) throw stale();
    }

    @Override
    public void fail(UUID jobId, long version, String reason) {
        var job =
                sql.reserve(
                        "SELECT * FROM "
                                + jobs
                                + " WHERE id=? AND version=? AND status IN ('PREPARING','RUNNING')"
                                + " FOR UPDATE",
                        PostgresRelayJobStore::readJob,
                        jobId,
                        version);
        if (job.isEmpty()) return;
        // The worker rolled back the polling transaction, including its reconciliation.
        // Recheck here and keep the binding reserved until every prior send has drained.
        boolean pending = reconcile(job.get()).pending();
        sql.update(
                """
                UPDATE %s SET status=?, version=version+1,error=?,updated_at=clock_timestamp(),
                              next_poll=clock_timestamp(),finished_at=CASE WHEN ? THEN NULL ELSE clock_timestamp() END
                WHERE id=?
                """
                        .formatted(jobs),
                pending ? Status.CANCELLING : Status.FAILED,
                reason,
                pending,
                jobId);
    }

    @Override
    public int cleanup() {
        var expired =
                sql.one(
                        """
                        SELECT id FROM %s WHERE finished_at < statement_timestamp()-interval '168 hours'
                        ORDER BY finished_at LIMIT 1 FOR UPDATE SKIP LOCKED
                        """
                                .formatted(jobs),
                        rs -> rs.getObject(1, UUID.class));
        if (expired.isEmpty()) return 0;
        var jobId = expired.get();
        int removed =
                sql.update(
                        """
                        DELETE FROM %1$s WHERE ctid IN (
                            SELECT ctid FROM %1$s WHERE job_id=? LIMIT 1000
                        )
                        """
                                .formatted(items),
                        jobId);
        if (removed < 1000) removed += sql.update("DELETE FROM " + jobs + " WHERE id=?", jobId);
        return removed;
    }

    @Override
    public Permit permit(
            UUID eventId, WorkerId workerId, long claimedVersion, String binding, int maxRate) {
        if (maxRate < 1) throw new IllegalArgumentException("Expected a positive rate ceiling");
        UUID jobId = lockByCopy(eventId);
        if (jobId == null) return Permit.STOP;
        // A fresh snapshot after taking the job lock sees prior ACKs and all permits
        // spent by another worker. Check ownership after the key lock and hold the
        // event claim only for this short transaction, never during the broker call.
        var window =
                sql.one(
                                """
                                SELECT i.status item_status, j.status, j.rate, j.permit_slot, j.permits_used,
                                       floor(extract(epoch FROM clock_timestamp()) * 10)::bigint slot
                                FROM %s j JOIN %s i ON i.job_id=j.id JOIN %s e ON e.id=i.event_id
                                WHERE i.event_id=? AND j.id=? AND j.binding COLLATE "C"=?
                                  AND e.status='PROCESSING' AND e.claimed_by=? AND e.version=? AND e.event_type=?
                                FOR SHARE OF e
                                """
                                        .formatted(jobs, items, events),
                                rs ->
                                        new Window(
                                                Status.valueOf(rs.getString("status")),
                                                ItemStatus.valueOf(rs.getString("item_status")),
                                                Math.min(maxRate, rs.getInt("rate")),
                                                rs.getLong("slot"),
                                                rs.getLong("permit_slot"),
                                                rs.getInt("permits_used")),
                                eventId,
                                jobId,
                                binding,
                                workerId.value(),
                                claimedVersion,
                                PostgresRelayStore.BULK_TYPE)
                        .orElse(null);
        if (window == null) return Permit.STOP;
        if (window.item() == ItemStatus.ACKNOWLEDGED) return Permit.ACKNOWLEDGED;
        if (window.item() != ItemStatus.QUEUED) return Permit.STOP;
        if (window.status() == Status.PAUSED) return Permit.PAUSED;
        if (window.status() != Status.RUNNING && window.status() != Status.CANCELLING)
            return Permit.STOP;
        if (!window.available()) return Permit.DEFER;
        sql.update(
                "UPDATE " + jobs + " SET permit_slot=?, permits_used=? WHERE id=?",
                window.slot(),
                window.usedNow() + 1,
                jobId);
        return Permit.ALLOW;
    }

    /**
     * @param status job state under the row lock
     * @param item persisted copy outcome
     * @param rate requested attempts per second
     * @param slot database time in tenths of a second
     * @param previous slot of the most recent permit
     * @param used attempts admitted in that slot
     */
    private record Window(
            Status status, ItemStatus item, int rate, long slot, long previous, int used) {
        int usedNow() {
            return slot == previous ? used : 0;
        }

        boolean available() {
            if (slot < previous) return false;
            // Group tenths for small rates so a slow poller cannot miss every eligible slot.
            if (rate < 10) return previous < 0 || slot * rate / 10 != previous * rate / 10;
            long tenth = slot % 10;
            long capacity = (tenth + 1) * rate / 10 - tenth * rate / 10;
            return usedNow() < capacity;
        }
    }

    @Override
    public void acknowledge(UUID eventId) {
        UUID jobId = lockByCopy(eventId);
        if (jobId == null) throw stale();
        // An ACK can arrive after the queue row was disabled or disappeared. Supersede
        // the provisional outcome without reopening the job or double-counting a retry.
        sql.update(
                """
                WITH confirmed AS (
                    UPDATE %1$s i SET status='ACKNOWLEDGED', finalizing=(prior.status='QUEUED')
                    FROM %1$s prior
                    WHERE i.event_id=? AND prior.event_id=i.event_id AND prior.status IN ('QUEUED','FAILED','UNKNOWN')
                    RETURNING prior.status
                )
                UPDATE %2$s SET acknowledged=acknowledged+1, updated_at=clock_timestamp(),
                    failed=failed-CASE WHEN c.status='FAILED' THEN 1 ELSE 0 END,
                    unknown_count=unknown_count-CASE WHEN c.status='UNKNOWN' THEN 1 ELSE 0 END
                FROM confirmed c WHERE id=?
                """
                        .formatted(items, jobs),
                eventId,
                jobId);
    }

    private @Nullable UUID lockByCopy(UUID eventId) {
        return sql.reserve(
                        """
                        SELECT j.id FROM %s j JOIN %s i ON j.id=i.job_id
                        WHERE i.event_id=? FOR UPDATE OF j
                        """
                                .formatted(jobs, items),
                        rs -> rs.getObject(1, UUID.class),
                        eventId)
                .orElse(null);
    }
}
