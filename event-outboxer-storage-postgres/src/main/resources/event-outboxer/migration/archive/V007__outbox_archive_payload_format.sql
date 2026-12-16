-- ADR-0025: mirror the dual payload lane + payload_format in the archive table.
-- See V006__outbox_payload_format.sql for rationale.

ALTER TABLE ${eventOutboxerSchema}.event_archive ALTER COLUMN payload DROP NOT NULL;

ALTER TABLE ${eventOutboxerSchema}.event_archive ADD COLUMN IF NOT EXISTS payload_binary BYTEA;

ALTER TABLE ${eventOutboxerSchema}.event_archive ADD COLUMN IF NOT EXISTS payload_format VARCHAR(64);

UPDATE ${eventOutboxerSchema}.event_archive SET payload_format = 'jackson-json' WHERE payload_format IS NULL;

ALTER TABLE ${eventOutboxerSchema}.event_archive ALTER COLUMN payload_format SET NOT NULL;

-- Constraint names can recur in other schemas. Keep an existing check in place.
DO $outbox$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
        WHERE conrelid = '${eventOutboxerSchema}.event_archive'::regclass
          AND conname = 'event_archive_payload_exactly_one'
    ) THEN
        ALTER TABLE ${eventOutboxerSchema}.event_archive
            ADD CONSTRAINT event_archive_payload_exactly_one
            CHECK ((payload IS NULL) <> (payload_binary IS NULL));
    END IF;
END
$outbox$;
