-- The same binding lookup as V011, ordered by archive time.
CREATE INDEX IF NOT EXISTS idx_archive_relay_binding
    ON ${eventOutboxerSchema}.event_archive (
        (CASE WHEN payload_format = 'jackson-json' AND jsonb_typeof(payload -> 'binding') = 'string'
              THEN md5(payload ->> 'binding') END),
        archived_at DESC, id DESC
    )
    WHERE event_type = 'outboxer-stream-relay';

-- The arrays preserve the order of the original response. Both the sources
-- and the copies can leave their respective tables before a client retries.
CREATE TABLE IF NOT EXISTS ${eventOutboxerSchema}.relay_requests (
    request_id  UUID         PRIMARY KEY,
    fingerprint VARCHAR(64)  NOT NULL CHECK (fingerprint ~ '^[0-9a-fA-F]{64}$'),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    source_ids  UUID[]       NOT NULL DEFAULT '{}',
    event_ids   UUID[]       NOT NULL DEFAULT '{}',
    CHECK (cardinality(source_ids) = cardinality(event_ids))
);

CREATE INDEX IF NOT EXISTS idx_relay_requests_created_at
    ON ${eventOutboxerSchema}.relay_requests (created_at);
