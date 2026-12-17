-- Start each recovery window at the transition into DISABLED. The trigger also
-- covers older workers and direct SQL writes during a rolling upgrade.
ALTER TABLE ${eventOutboxerSchema}.events ADD COLUMN IF NOT EXISTS disabled_at TIMESTAMPTZ;

-- A legacy row's last failure time is unknown. Give all such rows a full
-- window from this upgrade, preserving any timestamp on a subsequent run.
UPDATE ${eventOutboxerSchema}.events
SET disabled_at = (SELECT pg_catalog.clock_timestamp())
WHERE status = 'DISABLED' AND disabled_at IS NULL;

DO $outbox$
BEGIN
    IF pg_catalog.to_regprocedure('${eventOutboxerSchema}.set_event_disabled_at()') IS NULL THEN
        CREATE FUNCTION ${eventOutboxerSchema}.set_event_disabled_at()
        RETURNS trigger LANGUAGE plpgsql AS $trigger$
        BEGIN
            NEW.disabled_at := CASE WHEN NEW.status = 'DISABLED' THEN pg_catalog.clock_timestamp() END;
            RETURN NEW;
        END
        $trigger$;
    END IF;

    -- Skip the function on the normal publish / claim path and preserve an
    -- explicit failure timestamp supplied when importing disabled rows.
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
        WHERE tgrelid = '${eventOutboxerSchema}.events'::regclass
          AND tgname = 'events_set_disabled_at'
    ) THEN
        CREATE TRIGGER events_set_disabled_at
            BEFORE INSERT OR UPDATE OF status, disabled_at ON ${eventOutboxerSchema}.events
            FOR EACH ROW WHEN ((NEW.status = 'DISABLED') <> (NEW.disabled_at IS NOT NULL))
            EXECUTE FUNCTION ${eventOutboxerSchema}.set_event_disabled_at();
    END IF;
END
$outbox$;
