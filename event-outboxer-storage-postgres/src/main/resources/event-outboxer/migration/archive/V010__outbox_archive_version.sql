-- ADR-0033: preserve the last hot-row version across replay. Rows archived
-- before this migration or by a 0.10 writer have no known version.
ALTER TABLE ${eventOutboxerSchema}.event_archive ADD COLUMN IF NOT EXISTS version BIGINT;
