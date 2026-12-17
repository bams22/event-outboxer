-- Limit the index key even for very long output names. Search verifies the
-- full binding after the digest lookup. Other envelope encodings share the
-- NULL key so the relay can decode them in a separate, bounded scan.
CREATE INDEX IF NOT EXISTS idx_events_relay_binding
    ON ${eventOutboxerSchema}.events (
        (CASE WHEN payload_format = 'jackson-json' AND jsonb_typeof(payload -> 'binding') = 'string'
              THEN md5(payload ->> 'binding') END),
        status, created_at DESC, id DESC
    )
    WHERE event_type = 'outboxer-stream-relay';
