-- ADR-4: top-up exception manual resolution (Maker-Checker).
-- Proposal evidence is system-collected channel truth; evidence_ref/reason are operator notes only.
-- Reuses recon_stamp_db_role / recon_history_reject_mutation from V5.

CREATE TABLE topup_manual_resolution (
    id                          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topup_id                    BIGINT      NOT NULL REFERENCES topup_order (id),
    status                      TEXT        NOT NULL CHECK (status IN (
        'PENDING_APPROVAL', 'APPROVED', 'REJECTED', 'SUPERSEDED_BY_CHANNEL')),
    version                     BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    maker_id                    TEXT        NOT NULL,
    checker_id                  TEXT,
    target_status               TEXT        NOT NULL CHECK (target_status IN ('SUCCEEDED', 'FAILED')),
    evidence_channel            TEXT        NOT NULL,
    evidence_merchant_reference TEXT        NOT NULL,
    evidence_currency           TEXT        NOT NULL,
    evidence_amount             BIGINT      NOT NULL CHECK (evidence_amount > 0),
    evidence_channel_status     TEXT        NOT NULL CHECK (evidence_channel_status IN ('SUCCEEDED', 'FAILED')),
    evidence_channel_txn_id     TEXT,
    evidence_completed_at       TIMESTAMPTZ NOT NULL,
    -- Exact Instant.toString() snapshot (nanoseconds). TIMESTAMPTZ alone is microsecond-rounded.
    evidence_completed_at_raw   TEXT        NOT NULL,
    evidence_collected_at       TIMESTAMPTZ NOT NULL,
    evidence_ref                TEXT,
    reason                      TEXT        NOT NULL,
    reject_reason               TEXT,
    approved_at                 TIMESTAMPTZ,
    rejected_at                 TIMESTAMPTZ,
    superseded_at               TIMESTAMPTZ,
    created_at                  TIMESTAMPTZ NOT NULL,
    updated_at                  TIMESTAMPTZ NOT NULL,
    executed_db_role            TEXT        NOT NULL,
    CHECK (target_status = evidence_channel_status),
    CHECK (evidence_channel_status <> 'SUCCEEDED'
        OR (evidence_channel_txn_id IS NOT NULL AND btrim(evidence_channel_txn_id) <> '')),
    CHECK (status <> 'APPROVED' OR (
        checker_id IS NOT NULL AND checker_id <> maker_id AND approved_at IS NOT NULL)),
    CHECK (status <> 'REJECTED' OR (
        checker_id IS NOT NULL AND rejected_at IS NOT NULL
        AND reject_reason IS NOT NULL AND btrim(reject_reason) <> '')),
    CHECK (status <> 'SUPERSEDED_BY_CHANNEL' OR superseded_at IS NOT NULL)
);

CREATE UNIQUE INDEX topup_manual_resolution_one_pending_idx
    ON topup_manual_resolution (topup_id)
    WHERE status = 'PENDING_APPROVAL';

CREATE INDEX topup_manual_resolution_topup_idx
    ON topup_manual_resolution (topup_id, id);

CREATE TRIGGER topup_manual_resolution_stamp_db_role
    BEFORE INSERT OR UPDATE ON topup_manual_resolution
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();

CREATE FUNCTION topup_manual_resolution_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.status IN ('APPROVED', 'REJECTED', 'SUPERSEDED_BY_CHANNEL') THEN
            RAISE EXCEPTION 'topup_manual_resolution % is terminal (%)', OLD.id, OLD.status
                USING ERRCODE = 'restrict_violation';
        END IF;
        IF NEW.status IS DISTINCT FROM OLD.status
           AND NOT (OLD.status = 'PENDING_APPROVAL'
                    AND NEW.status IN ('APPROVED', 'REJECTED', 'SUPERSEDED_BY_CHANNEL')) THEN
            RAISE EXCEPTION 'illegal topup_manual_resolution transition % -> %', OLD.status, NEW.status
                USING ERRCODE = 'restrict_violation';
        END IF;
        IF NEW.topup_id IS DISTINCT FROM OLD.topup_id
           OR NEW.maker_id IS DISTINCT FROM OLD.maker_id
           OR NEW.target_status IS DISTINCT FROM OLD.target_status
           OR NEW.evidence_channel IS DISTINCT FROM OLD.evidence_channel
           OR NEW.evidence_merchant_reference IS DISTINCT FROM OLD.evidence_merchant_reference
           OR NEW.evidence_currency IS DISTINCT FROM OLD.evidence_currency
           OR NEW.evidence_amount IS DISTINCT FROM OLD.evidence_amount
           OR NEW.evidence_channel_status IS DISTINCT FROM OLD.evidence_channel_status
           OR NEW.evidence_channel_txn_id IS DISTINCT FROM OLD.evidence_channel_txn_id
           OR NEW.evidence_completed_at IS DISTINCT FROM OLD.evidence_completed_at
           OR NEW.evidence_completed_at_raw IS DISTINCT FROM OLD.evidence_completed_at_raw
           OR NEW.evidence_collected_at IS DISTINCT FROM OLD.evidence_collected_at
           OR NEW.evidence_ref IS DISTINCT FROM OLD.evidence_ref
           OR NEW.reason IS DISTINCT FROM OLD.reason
           OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
            RAISE EXCEPTION 'topup_manual_resolution immutable fields cannot change'
                USING ERRCODE = 'restrict_violation';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER topup_manual_resolution_guard
    BEFORE UPDATE ON topup_manual_resolution
    FOR EACH ROW EXECUTE FUNCTION topup_manual_resolution_guard();

CREATE TABLE topup_manual_resolution_history (
    id                          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    resolution_id               BIGINT      NOT NULL REFERENCES topup_manual_resolution (id),
    topup_id                    BIGINT      NOT NULL REFERENCES topup_order (id),
    action                      TEXT        NOT NULL CHECK (action IN (
        'PROPOSED', 'APPROVED', 'REJECTED', 'SUPERSEDED_BY_CHANNEL')),
    old_status                  TEXT        NOT NULL,
    new_status                  TEXT        NOT NULL,
    actor_type                  TEXT        NOT NULL CHECK (actor_type IN ('OPERATOR', 'SYSTEM')),
    actor_id                    TEXT        NOT NULL,
    resolution_version          BIGINT      NOT NULL,
    target_status               TEXT,
    evidence_channel_status     TEXT,
    evidence_amount             BIGINT,
    evidence_channel_txn_id     TEXT,
    evidence_completed_at       TIMESTAMPTZ,
    evidence_ref                TEXT,
    reason                      TEXT,
    result                      TEXT,
    executed_db_role            TEXT        NOT NULL,
    occurred_at                 TIMESTAMPTZ NOT NULL
);

CREATE INDEX topup_manual_resolution_history_idx
    ON topup_manual_resolution_history (resolution_id, id);

CREATE TRIGGER topup_manual_resolution_history_stamp_db_role
    BEFORE INSERT ON topup_manual_resolution_history
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();

CREATE TRIGGER topup_manual_resolution_history_no_update_delete
    BEFORE UPDATE OR DELETE ON topup_manual_resolution_history
    FOR EACH ROW EXECUTE FUNCTION recon_history_reject_mutation();

CREATE TRIGGER topup_manual_resolution_history_no_truncate
    BEFORE TRUNCATE ON topup_manual_resolution_history
    FOR EACH STATEMENT EXECUTE FUNCTION recon_history_reject_mutation();

GRANT SELECT, INSERT, UPDATE ON topup_manual_resolution TO ${appRole};
GRANT USAGE ON SEQUENCE topup_manual_resolution_id_seq TO ${appRole};
GRANT SELECT, INSERT ON topup_manual_resolution_history TO ${appRole};
GRANT USAGE ON SEQUENCE topup_manual_resolution_history_id_seq TO ${appRole};

GRANT SELECT ON topup_manual_resolution TO ${reconRole};
GRANT SELECT ON topup_manual_resolution_history TO ${reconRole};
