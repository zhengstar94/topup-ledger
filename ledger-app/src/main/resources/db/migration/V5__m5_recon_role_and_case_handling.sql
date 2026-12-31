-- M5: reconciliation gets its own runtime role, and differences get a maker-checker case workflow.
--   ${reconRole}: the only runtime role that writes reconciliation and case tables. On every ledger
--                 fact table (entries, wallets, orders, outbox, ...) it has SELECT and nothing else.
--   ${appRole}:   the transaction runtime role loses every privilege on the reconciliation tables.
-- Nothing in this migration (or the code using it) writes ledger entries or balances.

-- ---- privileges: move reconciliation from the transaction role to the reconciliation role ---------
REVOKE ALL ON settlement_ready, recon_batch, recon_file_line, recon_judgment, recon_judgment_history
    FROM ${appRole};
REVOKE ALL ON SEQUENCE recon_batch_id_seq FROM ${appRole};

GRANT USAGE ON SCHEMA public TO ${reconRole};
-- read-only on the ledger facts the judge compares against (and on everything else of the ledger)
GRANT SELECT ON account, wallet, ledger_transaction, ledger_entry, topup_order, exception_record, outbox_event,
    reversal_order, transfer_order, consumed_event, wallet_activity TO ${reconRole};
GRANT SELECT, INSERT ON settlement_ready TO ${reconRole};
GRANT SELECT, INSERT, UPDATE ON recon_batch TO ${reconRole};
GRANT USAGE ON SEQUENCE recon_batch_id_seq TO ${reconRole};
GRANT SELECT, INSERT ON recon_file_line TO ${reconRole};
GRANT SELECT, INSERT, UPDATE ON recon_judgment TO ${reconRole};
GRANT SELECT, INSERT ON recon_judgment_history TO ${reconRole};

-- ---- one ordering for everything that happens to a judgment or to its case ------------------------
CREATE SEQUENCE recon_event_seq;
GRANT USAGE ON SEQUENCE recon_event_seq TO ${reconRole};

-- ---- technical judgment version ---------------------------------------------------------------------
-- Starts at 1 and grows by one each time a rejudge really changes the judgment.
ALTER TABLE recon_judgment ADD COLUMN judgment_version BIGINT NOT NULL DEFAULT 1 CHECK (judgment_version >= 1);
ALTER TABLE recon_judgment_history ADD COLUMN new_version BIGINT;
ALTER TABLE recon_judgment_history ADD COLUMN event_seq BIGINT;
UPDATE recon_judgment_history h
   SET event_seq = nextval('recon_event_seq'),
       new_version = 1 + (SELECT COUNT(*) FROM recon_judgment_history p
                           WHERE p.judgment_id = h.judgment_id AND p.id <= h.id AND p.old_type <> 'NONE');
UPDATE recon_judgment j
   SET judgment_version = 1 + (SELECT COUNT(*) FROM recon_judgment_history p
                                WHERE p.judgment_id = j.id AND p.old_type <> 'NONE');
ALTER TABLE recon_judgment_history ALTER COLUMN new_version SET NOT NULL;
ALTER TABLE recon_judgment_history ALTER COLUMN event_seq SET NOT NULL;
ALTER TABLE recon_judgment_history ALTER COLUMN event_seq SET DEFAULT nextval('recon_event_seq');

-- ---- which database role really wrote the row -----------------------------------------------------
-- Stamped by a trigger from current_user. A value sent by the client, or a DEFAULT, is never trusted.
-- (SECURITY INVOKER on purpose: current_user is the role of the session that runs the statement.)
CREATE FUNCTION recon_stamp_db_role() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.executed_db_role := current_user;
    RETURN NEW;
END;
$$;

ALTER TABLE recon_batch ADD COLUMN executed_db_role TEXT;
ALTER TABLE recon_judgment ADD COLUMN executed_db_role TEXT;
ALTER TABLE recon_judgment_history ADD COLUMN executed_db_role TEXT;
-- rows written before this migration went through the transaction role of that time
UPDATE recon_batch SET executed_db_role = '${appRole}';
UPDATE recon_judgment SET executed_db_role = '${appRole}';
UPDATE recon_judgment_history SET executed_db_role = '${appRole}';
ALTER TABLE recon_batch ALTER COLUMN executed_db_role SET NOT NULL;
ALTER TABLE recon_judgment ALTER COLUMN executed_db_role SET NOT NULL;
ALTER TABLE recon_judgment_history ALTER COLUMN executed_db_role SET NOT NULL;

CREATE TRIGGER recon_batch_stamp_db_role
    BEFORE INSERT OR UPDATE ON recon_batch
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();
CREATE TRIGGER recon_judgment_stamp_db_role
    BEFORE INSERT OR UPDATE ON recon_judgment
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();
CREATE TRIGGER recon_judgment_history_stamp_db_role
    BEFORE INSERT ON recon_judgment_history
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();

-- ---- append-only history ----------------------------------------------------------------------------
CREATE FUNCTION recon_history_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$;
CREATE TRIGGER recon_judgment_history_no_update_delete
    BEFORE UPDATE OR DELETE ON recon_judgment_history
    FOR EACH ROW EXECUTE FUNCTION recon_history_reject_mutation();
CREATE TRIGGER recon_judgment_history_no_truncate
    BEFORE TRUNCATE ON recon_judgment_history
    FOR EACH STATEMENT EXECUTE FUNCTION recon_history_reject_mutation();

-- ---- the manual handling line: one case per difference -------------------------------------------
-- judgment_type (recon_judgment) is the technical line; case_status is the manual line.
-- A judgment that is MATCHED at import has no case.
CREATE TABLE recon_case (
    id                         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    judgment_id                BIGINT      NOT NULL UNIQUE REFERENCES recon_judgment (id),
    case_status                TEXT        NOT NULL CHECK (case_status IN (
        'OPEN', 'CLAIMED', 'INVESTIGATING', 'PENDING_APPROVAL', 'RESOLVED_CLOSED', 'REOPENED', 'SYSTEM_CLOSED')),
    -- optimistic lock: every write names the version it was based on
    version                    BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    claimed_by                 TEXT,
    -- the proposal currently waiting for (or last sent to) a checker
    maker_id                   TEXT,
    proposal_judgment_version  BIGINT,
    proposal_classification    TEXT,
    proposal_evidence_ref      TEXT,
    proposal_conclusion        TEXT,
    proposed_at                TIMESTAMPTZ,
    -- the approval that closed the case (kept until the next approval replaces it)
    resolution_maker_id        TEXT,
    checker_id                 TEXT,
    approved_judgment_version  BIGINT,
    resolution_classification  TEXT,
    resolution_evidence_ref    TEXT,
    resolution_conclusion      TEXT,
    resolved_at                TIMESTAMPTZ,
    opened_at                  TIMESTAMPTZ NOT NULL,
    updated_at                 TIMESTAMPTZ NOT NULL,
    executed_db_role           TEXT        NOT NULL,
    CHECK (case_status <> 'PENDING_APPROVAL' OR (maker_id IS NOT NULL AND proposal_judgment_version IS NOT NULL
        AND proposal_conclusion IS NOT NULL)),
    CHECK (case_status <> 'RESOLVED_CLOSED' OR (checker_id IS NOT NULL AND resolution_maker_id IS NOT NULL
        AND checker_id <> resolution_maker_id AND approved_judgment_version IS NOT NULL
        AND resolution_conclusion IS NOT NULL AND btrim(resolution_conclusion) <> ''))
);
CREATE INDEX recon_case_status_idx ON recon_case (case_status);
CREATE TRIGGER recon_case_stamp_db_role
    BEFORE INSERT OR UPDATE ON recon_case
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();

CREATE TABLE recon_case_history (
    id                        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_seq                 BIGINT      NOT NULL DEFAULT nextval('recon_event_seq'),
    case_id                   BIGINT      NOT NULL REFERENCES recon_case (id),
    judgment_id               BIGINT      NOT NULL REFERENCES recon_judgment (id),
    action                    TEXT        NOT NULL CHECK (action IN (
        'OPENED', 'CLAIMED', 'NOTE_ADDED', 'PROPOSAL_SUBMITTED', 'REJECTED', 'APPROVED', 'REOPENED',
        'SYSTEM_FACT_CHANGED', 'SYSTEM_CLOSED', 'SYSTEM_REOPENED')),
    old_status                TEXT        NOT NULL,
    new_status                TEXT        NOT NULL,
    actor_type                TEXT        NOT NULL CHECK (actor_type IN ('OPERATOR', 'SYSTEM')),
    actor_id                  TEXT        NOT NULL,
    reason                    TEXT,
    classification            TEXT,
    evidence_ref              TEXT,
    conclusion                TEXT,
    -- the technical judgment as it was when this row was written
    judgment_type             TEXT        NOT NULL,
    judgment_version          BIGINT      NOT NULL,
    -- the case version after this action
    case_version              BIGINT      NOT NULL,
    -- bound to an approval for good: who proposed, who approved, on which judgment version
    maker_id                  TEXT,
    checker_id                TEXT,
    approved_judgment_version BIGINT,
    executed_db_role          TEXT        NOT NULL,
    occurred_at               TIMESTAMPTZ NOT NULL,
    CHECK (action <> 'APPROVED' OR (maker_id IS NOT NULL AND checker_id IS NOT NULL AND maker_id <> checker_id
        AND approved_judgment_version IS NOT NULL)),
    CHECK (action NOT IN ('REJECTED', 'REOPENED') OR (reason IS NOT NULL AND btrim(reason) <> ''))
);
CREATE INDEX recon_case_history_idx ON recon_case_history (case_id, id);
CREATE TRIGGER recon_case_history_stamp_db_role
    BEFORE INSERT ON recon_case_history
    FOR EACH ROW EXECUTE FUNCTION recon_stamp_db_role();
CREATE TRIGGER recon_case_history_no_update_delete
    BEFORE UPDATE OR DELETE ON recon_case_history
    FOR EACH ROW EXECUTE FUNCTION recon_history_reject_mutation();
CREATE TRIGGER recon_case_history_no_truncate
    BEFORE TRUNCATE ON recon_case_history
    FOR EACH STATEMENT EXECUTE FUNCTION recon_history_reject_mutation();

GRANT SELECT, INSERT, UPDATE ON recon_case TO ${reconRole};
-- history: append only. No UPDATE / DELETE privilege, and the triggers above stop the table owner too.
GRANT SELECT, INSERT ON recon_case_history TO ${reconRole};

-- Differences judged before this migration get their case now (the stamp shows who ran the backfill).
INSERT INTO recon_case (judgment_id, case_status, opened_at, updated_at)
SELECT j.id, CASE WHEN j.judgment_type = 'NO_LONGER_APPLICABLE' THEN 'SYSTEM_CLOSED' ELSE 'OPEN' END,
       j.created_at, j.updated_at
  FROM recon_judgment j
 WHERE j.judgment_type <> 'MATCHED'
    OR EXISTS (SELECT 1 FROM recon_judgment_history h WHERE h.judgment_id = j.id AND h.old_type <> 'NONE')
 ORDER BY j.id;
UPDATE recon_case c SET case_status = 'SYSTEM_CLOSED'
  FROM recon_judgment j WHERE j.id = c.judgment_id AND j.judgment_type = 'MATCHED';
INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, actor_type, actor_id, reason,
    judgment_type, judgment_version, case_version, occurred_at)
SELECT c.id, c.judgment_id, 'OPENED', 'NONE', c.case_status, 'SYSTEM', 'migration-v5',
       'case created for a difference judged before the case workflow existed',
       j.judgment_type, j.judgment_version, c.version, c.updated_at
  FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id ORDER BY c.id;
