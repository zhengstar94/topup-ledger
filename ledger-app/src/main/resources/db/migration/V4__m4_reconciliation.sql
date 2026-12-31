-- M4: reconciliation against the channel's settlement files. Detection and tracking only:
-- nothing in this migration (or the code using it) writes ledger entries or balances.

-- The channel's explicit "files for day D are complete" marker, as received by the ledger.
CREATE TABLE settlement_ready (
    channel        TEXT        NOT NULL,
    settlement_day DATE        NOT NULL,
    received_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (channel, settlement_day)
);

CREATE TABLE recon_batch (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel                TEXT        NOT NULL,
    settlement_day         DATE        NOT NULL,
    file_hash              TEXT        NOT NULL,
    file_revision          TEXT,
    status                 TEXT        NOT NULL CHECK (status IN ('ACTIVE', 'SUPERSEDED', 'REJECTED')),
    reject_reason          TEXT,
    manifest_count         BIGINT,
    manifest_total         BIGINT,
    actual_count           BIGINT,
    actual_total           BIGINT,
    supersedes_batch_id    BIGINT REFERENCES recon_batch (id),
    superseded_by_batch_id BIGINT REFERENCES recon_batch (id) DEFERRABLE INITIALLY DEFERRED,
    file_content           TEXT        NOT NULL,
    imported_at            TIMESTAMPTZ NOT NULL,
    last_judged_at         TIMESTAMPTZ,
    -- importing the same file again never creates a second batch
    CONSTRAINT recon_batch_file_uq UNIQUE (channel, settlement_day, file_hash),
    CHECK ((status = 'REJECTED') = (reject_reason IS NOT NULL)),
    CHECK ((status = 'SUPERSEDED') = (superseded_by_batch_id IS NOT NULL))
);
-- at most one batch per channel and day is in force
CREATE UNIQUE INDEX recon_batch_one_active_uq ON recon_batch (channel, settlement_day) WHERE status = 'ACTIVE';

-- Every data line of an accepted file, kept verbatim as evidence (including duplicates).
CREATE TABLE recon_file_line (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id           BIGINT      NOT NULL REFERENCES recon_batch (id),
    line_no            INT         NOT NULL,
    merchant_reference TEXT        NOT NULL,
    channel_txn_id     TEXT        NOT NULL,
    amount             BIGINT      NOT NULL,
    currency           TEXT        NOT NULL,
    completed_at       TIMESTAMPTZ NOT NULL,
    raw                TEXT        NOT NULL,
    CONSTRAINT recon_file_line_uq UNIQUE (batch_id, line_no)
);
CREATE INDEX recon_file_line_ref_idx ON recon_file_line (batch_id, merchant_reference);

CREATE TABLE recon_judgment (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id           BIGINT      NOT NULL REFERENCES recon_batch (id),
    channel            TEXT        NOT NULL,
    merchant_reference TEXT        NOT NULL,
    judgment_type      TEXT        NOT NULL CHECK (judgment_type IN (
        'MATCHED', 'TIMING_PENDING', 'DUPLICATE', 'INTERNAL_ORDER_MISSING', 'TXN_ID_MISMATCH', 'AMOUNT_MISMATCH',
        'CHANNEL_SUCCESS_INTERNAL_NOT_POSTED', 'STATUS_CONFLICT', 'CHANNEL_RECORD_MISSING', 'STALE_PENDING',
        'NO_LONGER_APPLICABLE')),
    direction          TEXT        NOT NULL CHECK (direction IN ('CHANNEL_ONLY', 'INTERNAL_ONLY', 'BOTH')),
    notes              TEXT        NOT NULL DEFAULT '',
    detail             TEXT        NOT NULL,
    tracking_status    TEXT        NOT NULL CHECK (tracking_status IN ('OPEN', 'CLOSED')),
    tracking_note      TEXT,
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL,
    -- one primary judgment per order per batch
    CONSTRAINT recon_judgment_primary_uq UNIQUE (batch_id, channel, merchant_reference)
);
CREATE INDEX recon_judgment_ref_idx ON recon_judgment (merchant_reference);

CREATE TABLE recon_judgment_history (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    judgment_id   BIGINT      NOT NULL REFERENCES recon_judgment (id),
    old_type      TEXT        NOT NULL,
    new_type      TEXT        NOT NULL,
    old_direction TEXT        NOT NULL,
    new_direction TEXT        NOT NULL,
    old_notes     TEXT        NOT NULL,
    new_notes     TEXT        NOT NULL,
    reason        TEXT        NOT NULL,
    changed_at    TIMESTAMPTZ NOT NULL
);
CREATE INDEX recon_judgment_history_idx ON recon_judgment_history (judgment_id, id);

GRANT SELECT, INSERT ON settlement_ready TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON recon_batch TO ${appRole};
GRANT USAGE ON SEQUENCE recon_batch_id_seq TO ${appRole};
GRANT SELECT, INSERT ON recon_file_line TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON recon_judgment TO ${appRole};
GRANT SELECT, INSERT ON recon_judgment_history TO ${appRole};
