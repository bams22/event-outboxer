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

import io.github.bams22.outboxer.domain.exception.EventStoreException;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Copy;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Source;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.storage.postgres.internal.EventRows;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * PostgreSQL relay administration queries and request receipts (V011 through V014).
 * The caller must wrap the receipt, archive locks and publication in the same outbox
 * transaction and roll it back if the action fails.
 */
public final class PostgresRelayStore implements RelayStore {
    private static final String COLUMNS =
            "id, created_at, priority, last_fail_reason, payload_format, payload, payload_binary";
    private static final String RELAY = "event_type = 'outboxer-stream-relay'";
    static final String BULK_TYPE = "outboxer-stream-relay-bulk";
    private static final String BULK = "event_type = '" + BULK_TYPE + "'";
    // Keep this expression identical to the V011 through V014 index keys.
    private static final String DIGEST =
            """
            (CASE WHEN payload_format = 'jackson-json' AND jsonb_typeof(payload -> 'binding') = 'string'
                  THEN md5(payload ->> 'binding') END)
            """;

    private final OutboxJdbcRunner jdbc;
    private final SchemaResolver tables;
    private final boolean archiveEnabled;

    public PostgresRelayStore(
            ConnectionSupplier connections, PostgresStorageProperties properties) {
        jdbc = new OutboxJdbcRunner(connections);
        tables = new SchemaResolver(properties);
        archiveEnabled = properties.archiveEnabled();
    }

    @Override
    public boolean archiveEnabled() {
        return archiveEnabled;
    }

    @Override
    public List<Candidate> candidates(
            String binding,
            Source source,
            Instant from,
            Instant until,
            @Nullable Cursor after,
            int limit) {
        var query = new Search(binding, source, from, until, after, limit);
        try {
            return jdbc.queryList(query.sql(tables), query, PostgresRelayStore::candidate);
        } catch (SQLException ex) {
            throw new EventStoreException("Relay search failed", ex);
        }
    }

    @Override
    public List<Candidate> lock(List<UUID> ids) {
        String sql =
                "SELECT "
                        + COLUMNS
                        + ", archived_at FROM "
                        + tables.archive()
                        + " WHERE "
                        + "("
                        + RELAY
                        + " OR "
                        + BULK
                        + ")"
                        + " AND id = ANY(?) ORDER BY id FOR UPDATE";
        try {
            return jdbc.queryList(
                    sql,
                    ps -> {
                        var connection = ps.getConnection();
                        requireTransaction(connection);
                        ps.setArray(1, connection.createArrayOf("uuid", ids.toArray()));
                    },
                    PostgresRelayStore::candidate);
        } catch (SQLException ex) {
            throw new EventStoreException("Locking relay originals failed", ex);
        }
    }

    @Override
    public List<Copy> once(UUID requestId, String fingerprint, Supplier<List<Copy>> action) {
        if (!fingerprint.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("Expected a hexadecimal SHA-256 fingerprint");
        }
        try {
            return jdbc.doWork(
                    conn -> {
                        requireTransaction(conn);
                        // A competing insert may commit after our first snapshot. The receipt
                        // lookup following ON CONFLICT needs to observe that commit.
                        if (conn.getTransactionIsolation()
                                != Connection.TRANSACTION_READ_COMMITTED) {
                            throw new IllegalStateException(
                                    "Relay republishing requires a READ COMMITTED transaction");
                        }
                        purgeExpired(conn);
                        if (!reserve(conn, requestId, fingerprint)) {
                            return receipt(conn, requestId, fingerprint);
                        }
                        var copies = List.copyOf(action.get());
                        saveReceipt(conn, requestId, copies);
                        return copies;
                    });
        } catch (SQLException ex) {
            throw new EventStoreException("Recording relay request failed", ex);
        }
    }

    private static void requireTransaction(Connection conn) throws SQLException {
        if (conn.getAutoCommit()) {
            throw new IllegalStateException("Republishing requires an outbox transaction");
        }
    }

    private void purgeExpired(Connection conn) throws SQLException {
        // The retry window measures elapsed hours, including across daylight saving changes.
        String sql =
                """
                DELETE FROM %1$s WHERE request_id IN (
                    SELECT request_id FROM %1$s
                    WHERE created_at < now() - interval '168 hours'
                    ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED
                )
                """
                        .formatted(tables.relayRequests());
        try (var ps = conn.prepareStatement(sql)) {
            ps.executeUpdate();
        }
    }

    // The unique key makes concurrent submitters wait for the owner to commit or roll back.
    // A separate statement gets a fresh READ COMMITTED snapshot after that wait.
    private boolean reserve(Connection conn, UUID requestId, String fingerprint)
            throws SQLException {
        String sql =
                "INSERT INTO "
                        + tables.relayRequests()
                        + " (request_id, fingerprint) VALUES (?, ?) ON CONFLICT (request_id) DO"
                        + " NOTHING";
        try (var ps = conn.prepareStatement(sql)) {
            ps.setObject(1, requestId);
            ps.setString(2, fingerprint);
            return ps.executeUpdate() == 1;
        }
    }

    private List<Copy> receipt(Connection conn, UUID requestId, String fingerprint)
            throws SQLException {
        String sql =
                "SELECT fingerprint, source_ids, event_ids FROM "
                        + tables.relayRequests()
                        + " WHERE request_id = ?";
        try (var ps = conn.prepareStatement(sql)) {
            ps.setObject(1, requestId);
            try (var rs = ps.executeQuery()) {
                if (!rs.next() || !fingerprint.equals(rs.getString("fingerprint"))) {
                    throw new Conflict("Request ID already used for a different selection");
                }
                UUID[] sources = (UUID[]) rs.getArray("source_ids").getArray();
                UUID[] events = (UUID[]) rs.getArray("event_ids").getArray();
                var copies = new ArrayList<Copy>(sources.length);
                for (int i = 0; i < sources.length; i++) {
                    copies.add(new Copy(sources[i], events[i]));
                }
                return List.copyOf(copies);
            }
        }
    }

    private void saveReceipt(Connection conn, UUID requestId, List<Copy> copies)
            throws SQLException {
        String sql =
                "UPDATE "
                        + tables.relayRequests()
                        + " SET source_ids = ?, event_ids = ? WHERE request_id = ?";
        try (var ps = conn.prepareStatement(sql)) {
            ps.setArray(
                    1, conn.createArrayOf("uuid", copies.stream().map(Copy::sourceId).toArray()));
            ps.setArray(
                    2, conn.createArrayOf("uuid", copies.stream().map(Copy::eventId).toArray()));
            ps.setObject(3, requestId);
            if (ps.executeUpdate() != 1) {
                throw new SQLException("Missing relay request");
            }
        }
    }

    private static Candidate candidate(ResultSet rs) throws SQLException {
        Instant archivedAt = EventRows.instantOrNull(rs.getTimestamp("archived_at"));
        return new Candidate(
                rs.getObject("id", UUID.class),
                EventRows.instant(rs.getTimestamp("created_at")),
                archivedAt,
                rs.getShort("priority"),
                archivedAt != null
                        && PostgresEventStore.COALESCED_REASON.equals(
                                rs.getString("last_fail_reason")),
                rs.getString("payload_format"),
                EventRows.readPayload(rs));
    }

    /**
     * Merge two disjoint index ranges per relay type within one snapshot. Each branch has its own
     * limit so the outer sort never needs the entire time window.
     * @param binding exact saved output name
     * @param source archive or live event status
     * @param from inclusive lower time bound
     * @param until exclusive upper time bound
     * @param after last inspected candidate, absent for the first page
     * @param limit maximum candidates to return
     */
    record Search(
            String binding,
            Source source,
            Instant from,
            Instant until,
            @Nullable Cursor after,
            int limit)
            implements OutboxJdbcRunner.ParameterBinder {

        Search {
            // A timestamp between two PostgreSQL microseconds cannot tie with an existing row.
            if (after != null && after.time().getNano() % 1000 != 0) {
                if (after.time().isBefore(until)) {
                    until = after.time();
                }
                after = null;
            }
        }

        String sql(SchemaResolver tables) {
            boolean archive = source == Source.ARCHIVED;
            String time = archive ? "archived_at" : "created_at";
            String table = archive ? tables.archive() : tables.events();
            String archivedAt = archive ? "archived_at" : "NULL::timestamptz AS archived_at";
            String base = "SELECT %s, %s FROM %s WHERE ".formatted(COLUMNS, archivedAt, table);
            String window =
                    (archive ? "" : "AND status = ? ")
                            + "AND %1$s >= ? AND %1$s < ?".formatted(time)
                            + (after == null ? "" : " AND (" + time + ", id) < (?, ?)");
            String order = time + " DESC, id DESC LIMIT ?";
            // PostgreSQL 15 otherwise estimates the digest and its exact recheck as independent
            // filters. COALESCE keeps the recheck from driving that estimate down to one row.
            // IS NULL does not imply a constant sort key to the planner, so spell it out to
            // let the fallback walk the same index in order and stop at its own LIMIT.
            return branches(base + RELAY, window, order)
                    + " UNION ALL "
                    + branches(base + BULK, window, order)
                    + " ORDER BY "
                    + order;
        }

        private static String branches(String base, String window, String order) {
            return """
            (%1$s = md5(?) AND COALESCE((payload ->> 'binding') COLLATE "C" = ?, FALSE)
             %2$s ORDER BY %3$s)
            UNION ALL
            (%1$s IS NULL %2$s ORDER BY %4$s, %3$s)
            """
                    .formatted(base + " AND " + DIGEST, window, order, DIGEST);
        }

        @Override
        public void bind(PreparedStatement ps) throws SQLException {
            int index = 1;
            for (int branch = 0; branch < 4; branch++) {
                if (branch % 2 == 0) {
                    ps.setString(index++, binding);
                    ps.setString(index++, binding);
                }
                if (source != Source.ARCHIVED) {
                    ps.setString(index++, source.name());
                }
                ps.setTimestamp(index++, ceilMicros(from));
                ps.setTimestamp(index++, ceilMicros(until));
                if (after != null) {
                    ps.setTimestamp(index++, Timestamp.from(after.time()));
                    ps.setObject(index++, after.id());
                }
                ps.setInt(index++, limit);
            }
            ps.setInt(index, limit);
        }

        // PostgreSQL stores microseconds. Both ends of [from, until) must round up.
        private static Timestamp ceilMicros(Instant value) {
            int remainder = value.getNano() % 1000;
            return Timestamp.from(remainder == 0 ? value : value.plusNanos(1000 - remainder));
        }
    }
}
