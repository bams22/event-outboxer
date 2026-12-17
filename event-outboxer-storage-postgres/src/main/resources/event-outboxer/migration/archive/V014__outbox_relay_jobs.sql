CREATE INDEX IF NOT EXISTS idx_archive_bulk_relay_binding
    ON ${eventOutboxerSchema}.event_archive (
        (CASE WHEN payload_format = 'jackson-json' AND jsonb_typeof(payload -> 'binding') = 'string'
              THEN md5(payload ->> 'binding') END),
        archived_at DESC, id DESC
    )
    WHERE event_type = 'outboxer-stream-relay-bulk';

-- Keep the operator's original instants losslessly for idempotent request comparison.
-- The effective upper bound and all storage cursors have database precision.
CREATE TABLE IF NOT EXISTS ${eventOutboxerSchema}.relay_jobs (
    id              UUID PRIMARY KEY,
    binding         TEXT NOT NULL,
    requested_from  TEXT NOT NULL,
    requested_until TEXT NOT NULL,
    field_path      TEXT,
    match_value     TEXT,
    json_value      BOOLEAN NOT NULL,
    scan_until      TIMESTAMPTZ NOT NULL,
    cursor_at       TIMESTAMPTZ,
    cursor_id       UUID,
    status          VARCHAR(16) NOT NULL DEFAULT 'PREPARING'
                    CHECK (status IN ('PREPARING','READY','RUNNING','PAUSED','CANCELLING','CANCELLED','COMPLETED','FAILED')),
    rate            INTEGER NOT NULL CHECK (rate > 0),
    version         BIGINT NOT NULL DEFAULT 0,
    inspected       BIGINT NOT NULL DEFAULT 0,
    excluded        BIGINT NOT NULL DEFAULT 0,
    selected        BIGINT NOT NULL DEFAULT 0,
    queued          BIGINT NOT NULL DEFAULT 0,
    acknowledged    BIGINT NOT NULL DEFAULT 0,
    failed          BIGINT NOT NULL DEFAULT 0,
    unknown_count   BIGINT NOT NULL DEFAULT 0,
    skipped         BIGINT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    error           TEXT,
    next_poll       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    permit_slot     BIGINT NOT NULL DEFAULT -1,
    permits_used    INTEGER NOT NULL DEFAULT 0,
    CHECK (queued + skipped <= selected),
    CHECK (acknowledged + failed + unknown_count <= queued),
    CHECK (selected + excluded = inspected)
);

-- A digest also admits binding names larger than a B-tree key.
CREATE UNIQUE INDEX IF NOT EXISTS uq_relay_jobs_active_binding
    ON ${eventOutboxerSchema}.relay_jobs (md5(binding)) WHERE finished_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_relay_jobs_due
    ON ${eventOutboxerSchema}.relay_jobs (next_poll, id) WHERE status IN ('PREPARING','RUNNING','CANCELLING');
CREATE INDEX IF NOT EXISTS idx_relay_jobs_finished
    ON ${eventOutboxerSchema}.relay_jobs (finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_relay_jobs_created
    ON ${eventOutboxerSchema}.relay_jobs (created_at DESC, id DESC);

-- Intentionally independent of archive retention and outbox row lifetimes.
CREATE TABLE IF NOT EXISTS ${eventOutboxerSchema}.relay_job_items (
    job_id       UUID NOT NULL REFERENCES ${eventOutboxerSchema}.relay_jobs(id),
    source_id    UUID NOT NULL,
    archived_at  TIMESTAMPTZ NOT NULL,
    event_id     UUID,
    status       VARCHAR(16) NOT NULL DEFAULT 'SELECTED'
                 CHECK (status IN ('SELECTED','QUEUED','ACKNOWLEDGED','FAILED','UNKNOWN','SKIPPED')),
    finalizing   BOOLEAN NOT NULL DEFAULT FALSE CHECK (NOT finalizing OR status='ACKNOWLEDGED'),
    PRIMARY KEY (job_id, source_id),
    CHECK ((event_id IS NULL) = (status IN ('SELECTED','SKIPPED')))
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_relay_job_items_event
    ON ${eventOutboxerSchema}.relay_job_items (event_id) WHERE event_id IS NOT NULL;
-- Confirmed copies retain a batch slot until the outbox worker finishes their rows.
CREATE INDEX IF NOT EXISTS idx_relay_job_items_outstanding
    ON ${eventOutboxerSchema}.relay_job_items (job_id, event_id) WHERE status='QUEUED' OR finalizing;
CREATE INDEX IF NOT EXISTS idx_relay_job_items_by_status
    ON ${eventOutboxerSchema}.relay_job_items (job_id, status, archived_at DESC, source_id DESC);
CREATE INDEX IF NOT EXISTS idx_relay_job_items_page
    ON ${eventOutboxerSchema}.relay_job_items (job_id, archived_at DESC, source_id DESC);
