-- Build these after V015 releases the ALTER TABLE lock. The V003 index on
-- created_at continues to serve the operator's creation-time filters.
CREATE INDEX IF NOT EXISTS idx_events_disabled_at
    ON ${eventOutboxerSchema}.events (disabled_at, id)
    WHERE status = 'DISABLED';

CREATE INDEX IF NOT EXISTS idx_events_type_disabled_at
    ON ${eventOutboxerSchema}.events (event_type, disabled_at, id)
    WHERE status = 'DISABLED';
