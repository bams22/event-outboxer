-- Keep this marker after a sender consumes the corresponding request.
CREATE TABLE IF NOT EXISTS handled_confirmations (
    event_id     UUID        PRIMARY KEY,
    handled_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS confirmation_requests (
    event_id     UUID         PRIMARY KEY REFERENCES handled_confirmations(event_id),
    order_id     UUID         NOT NULL REFERENCES orders(id),
    email        VARCHAR(256) NOT NULL,
    total_cents  BIGINT       NOT NULL
);
