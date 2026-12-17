-- Same lookup as V011, in a separate range to avoid rebuilding an existing index.
CREATE INDEX IF NOT EXISTS idx_events_bulk_relay_binding
    ON ${eventOutboxerSchema}.events (
        (CASE WHEN payload_format = 'jackson-json' AND jsonb_typeof(payload -> 'binding') = 'string'
              THEN md5(payload ->> 'binding') END),
        status, created_at DESC, id DESC
    )
    WHERE event_type = 'outboxer-stream-relay-bulk';
