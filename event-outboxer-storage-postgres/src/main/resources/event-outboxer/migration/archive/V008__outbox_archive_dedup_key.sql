-- ADR-0033: carry the coalescing dedup key (ADR-0021) into the archive for audit
-- and replay. The pending-event index in V004 serves claim-time coalescing.

ALTER TABLE ${eventOutboxerSchema}.event_archive ADD COLUMN IF NOT EXISTS dedup_key VARCHAR(256);
