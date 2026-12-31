-- M1: double-entry ledger, wallets, idempotency, top-up orders, exception records, outbox.
-- Runs as the migration account (owner of every table). ${appRole} is the runtime account and owns nothing.

CREATE TABLE account (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type       TEXT        NOT NULL CHECK (type IN ('CHANNEL_CLEARING', 'CUSTOMER_WALLET')),
    channel    TEXT,
    currency   TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    CHECK ((type = 'CHANNEL_CLEARING') = (channel IS NOT NULL))
);
CREATE UNIQUE INDEX account_clearing_channel_uq ON account (channel) WHERE type = 'CHANNEL_CLEARING';

CREATE TABLE wallet (
    account_id BIGINT PRIMARY KEY REFERENCES account (id),
    client_id  TEXT        NOT NULL,
    currency   TEXT        NOT NULL,
    balance    BIGINT      NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT wallet_balance_non_negative CHECK (balance >= 0)
);

CREATE TABLE ledger_transaction (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type               TEXT        NOT NULL CHECK (type IN ('TOPUP', 'REVERSAL', 'TRANSFER')),
    business_id        TEXT        NOT NULL,
    origin_business_id TEXT,
    created_at         TIMESTAMPTZ NOT NULL,
    -- "one business operation posts at most once"
    CONSTRAINT ledger_transaction_business_uq UNIQUE (type, business_id)
);

CREATE TABLE ledger_entry (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id BIGINT      NOT NULL REFERENCES ledger_transaction (id),
    line_no        SMALLINT    NOT NULL,
    account_id     BIGINT      NOT NULL REFERENCES account (id),
    direction      TEXT        NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount         BIGINT      NOT NULL CHECK (amount > 0),
    currency       TEXT        NOT NULL,
    business_id    TEXT        NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL,
    CONSTRAINT ledger_entry_line_uq UNIQUE (transaction_id, line_no)
);
CREATE INDEX ledger_entry_account_idx ON ledger_entry (account_id, id);
CREATE INDEX ledger_entry_business_idx ON ledger_entry (business_id);

-- Entries are append-only: reject UPDATE / DELETE / TRUNCATE for every role that is subject to triggers.
CREATE FUNCTION ledger_entry_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entry is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$;
CREATE TRIGGER ledger_entry_no_update_delete
    BEFORE UPDATE OR DELETE ON ledger_entry
    FOR EACH ROW EXECUTE FUNCTION ledger_entry_reject_mutation();
CREATE TRIGGER ledger_entry_no_truncate
    BEFORE TRUNCATE ON ledger_entry
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_entry_reject_mutation();

-- Every ledger transaction must balance when its database transaction commits.
CREATE FUNCTION ledger_transaction_must_balance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    debit_total  BIGINT;
    credit_total BIGINT;
BEGIN
    SELECT COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0),
           COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)
      INTO debit_total, credit_total
      FROM ledger_entry
     WHERE transaction_id = NEW.transaction_id;
    IF debit_total <> credit_total THEN
        RAISE EXCEPTION 'ledger transaction % is unbalanced: debit % <> credit %',
            NEW.transaction_id, debit_total, credit_total
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER ledger_entry_balanced
    AFTER INSERT ON ledger_entry
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_transaction_must_balance();

CREATE TABLE idempotency_record (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    client_id        TEXT        NOT NULL,
    idempotency_key  TEXT        NOT NULL,
    operation        TEXT        NOT NULL,
    request_hash     TEXT        NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('PROCESSING', 'COMPLETED')),
    lease_token      UUID        NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    response_status  INT,
    response_body    TEXT,
    created_at       TIMESTAMPTZ NOT NULL,
    completed_at     TIMESTAMPTZ,
    CONSTRAINT idempotency_record_key_uq UNIQUE (client_id, idempotency_key)
);

CREATE TABLE topup_order (
    id                       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    client_id                TEXT        NOT NULL,
    idempotency_key          TEXT        NOT NULL,
    wallet_id                BIGINT      NOT NULL REFERENCES wallet (account_id),
    channel                  TEXT        NOT NULL,
    merchant_reference       TEXT        NOT NULL,
    amount                   BIGINT      NOT NULL CHECK (amount > 0),
    currency                 TEXT        NOT NULL,
    status                   TEXT        NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    channel_txn_id           TEXT,
    channel_completed_at     TIMESTAMPTZ,
    confirmation_received_at TIMESTAMPTZ,
    needs_inquiry            BOOLEAN     NOT NULL DEFAULT TRUE,
    last_submit_result       TEXT,
    last_inquiry_at          TIMESTAMPTZ,
    last_inquiry_result      TEXT,
    resend_count             INT         NOT NULL DEFAULT 0 CHECK (resend_count >= 0),
    needs_manual_handling    BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at               TIMESTAMPTZ NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL,
    CONSTRAINT topup_order_reference_uq UNIQUE (channel, merchant_reference),
    CONSTRAINT topup_order_idempotency_uq UNIQUE (client_id, idempotency_key),
    -- a terminal order always carries the confirmation timestamps; a PENDING one never does
    CHECK ((status = 'PENDING') = (confirmation_received_at IS NULL))
);
CREATE INDEX topup_order_pending_idx ON topup_order (id) WHERE status = 'PENDING';

-- Terminal states are immutable.
CREATE FUNCTION topup_order_guard_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status <> 'PENDING' AND (NEW.status <> OLD.status OR NEW.amount <> OLD.amount) THEN
        RAISE EXCEPTION 'topup_order % is terminal (%) and cannot change', OLD.id, OLD.status
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER topup_order_terminal_immutable
    BEFORE UPDATE ON topup_order
    FOR EACH ROW EXECUTE FUNCTION topup_order_guard_terminal();

CREATE TABLE exception_record (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type        TEXT        NOT NULL,
    business_id TEXT        NOT NULL,
    channel     TEXT,
    fingerprint TEXT        NOT NULL,
    detail      TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    -- the same anomaly arriving again does not create a second record
    CONSTRAINT exception_record_uq UNIQUE (type, business_id, fingerprint)
);

CREATE TABLE outbox_event (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id         UUID        NOT NULL UNIQUE,
    event_type       TEXT        NOT NULL,
    business_id      TEXT        NOT NULL,
    wallet_id        BIGINT      NOT NULL,
    payload          TEXT        NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT', 'NEEDS_MANUAL_REPLAY')),
    claim_token      UUID,
    claim_expires_at TIMESTAMPTZ,
    attempts         INT         NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL,
    sent_at          TIMESTAMPTZ,
    CHECK ((status = 'CLAIMED') = (claim_token IS NOT NULL AND claim_expires_at IS NOT NULL) OR status = 'SENT')
);
CREATE INDEX outbox_event_due_idx ON outbox_event (status, next_attempt_at);
CREATE INDEX outbox_event_business_idx ON outbox_event (business_id);

-- Runtime account privileges: no ownership, no DDL, no DELETE anywhere; entries are INSERT + SELECT only.
GRANT USAGE ON SCHEMA public TO ${appRole};
GRANT SELECT, INSERT ON account TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON wallet TO ${appRole};
GRANT SELECT, INSERT ON ledger_transaction TO ${appRole};
GRANT SELECT, INSERT ON ledger_entry TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON idempotency_record TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON topup_order TO ${appRole};
GRANT SELECT, INSERT ON exception_record TO ${appRole};
GRANT SELECT, INSERT, UPDATE ON outbox_event TO ${appRole};
