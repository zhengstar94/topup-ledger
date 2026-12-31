-- M3: outbox delivery bookkeeping and the consumer side (wallet activity feed).

ALTER TABLE outbox_event ADD COLUMN replay_count INT NOT NULL DEFAULT 0;
ALTER TABLE outbox_event ADD COLUMN last_claimed_at TIMESTAMPTZ;

-- Consumer de-duplication: one row per event_id ever applied.
CREATE TABLE consumed_event (
    event_id        UUID PRIMARY KEY,
    first_topic     TEXT        NOT NULL,
    first_partition INT         NOT NULL,
    first_offset    BIGINT      NOT NULL,
    delivery_count  INT         NOT NULL DEFAULT 1,
    consumed_at     TIMESTAMPTZ NOT NULL
);

-- What the consumer builds from the events. Written in the same transaction as consumed_event.
CREATE TABLE wallet_activity (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     UUID        NOT NULL REFERENCES consumed_event (event_id),
    event_seq    BIGINT      NOT NULL,
    wallet_id    BIGINT      NOT NULL,
    event_type   TEXT        NOT NULL,
    business_id  TEXT        NOT NULL,
    amount_delta BIGINT      NOT NULL,
    currency     TEXT        NOT NULL,
    occurred_at  TIMESTAMPTZ NOT NULL,
    recorded_at  TIMESTAMPTZ NOT NULL,
    CONSTRAINT wallet_activity_event_uq UNIQUE (event_id)
);
CREATE INDEX wallet_activity_wallet_idx ON wallet_activity (wallet_id, event_seq);
CREATE INDEX wallet_activity_business_idx ON wallet_activity (business_id);

GRANT SELECT, INSERT, UPDATE ON consumed_event TO ${appRole};
GRANT SELECT, INSERT ON wallet_activity TO ${appRole};
