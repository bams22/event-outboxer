-- Manual Flyway history rollback from event-outboxer 0.11.0 to 0.10.0.
-- Stop 0.11.0 migrators and run this before starting a 0.10.0 migrator.
-- Check the history table name below, especially if you manage migrations yourself.
-- Restore only successful SQL rows with a known 0.11.0 checksum.
-- Keep any applied V010 and later migrations and their history entries.
WITH known (version, script, previous_checksum, new_checksum) AS (
    VALUES
        ('001', 'V001__outbox_core.sql',                          816058464,  1561767547),
        ('002', 'V002__outbox_archive.sql',                     -1689026511,   810247921),
        ('003', 'V003__outbox_admin_index.sql',                  1768941152, -1359433782),
        ('004', 'V004__outbox_dedup_key.sql',                    -979104087, -1050590456),
        ('005', 'V005__outbox_entity_locks.sql',                  852237924,  1136475387),
        ('006', 'V006__outbox_payload_format.sql',              -2068661923,   622398170),
        ('007', 'V007__outbox_archive_payload_format.sql',       1078980535, -1157394864),
        ('008', 'V008__outbox_archive_dedup_key.sql',            1785112549,    72573242),
        ('009', 'V009__outbox_archive_replay_index.sql',         1269824569, -1083480154)
)
UPDATE event_outboxer.flyway_schema_history AS history
SET checksum = known.previous_checksum
FROM known
WHERE history.success
  AND history.type = 'SQL'
  AND history.version = known.version
  AND history.script = known.script
  AND history.checksum = known.new_checksum;
