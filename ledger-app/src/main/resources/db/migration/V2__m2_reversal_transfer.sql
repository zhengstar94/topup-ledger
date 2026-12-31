-- M2: full reversal of a succeeded top-up, and wallet-to-wallet transfer.

CREATE TABLE reversal_order (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reversal_reference TEXT        NOT NULL UNIQUE,
    topup_id           BIGINT      NOT NULL REFERENCES topup_order (id),
    merchant_reference TEXT        NOT NULL,
    wallet_id          BIGINT      NOT NULL REFERENCES wallet (account_id),
    amount             BIGINT      NOT NULL CHECK (amount > 0),
    currency           TEXT        NOT NULL,
    status             TEXT        NOT NULL CHECK (status IN ('PENDING_INSUFFICIENT_FUNDS', 'SUCCEEDED')),
    client_id          TEXT        NOT NULL,
    idempotency_key    TEXT        NOT NULL,
    retry_count        INT         NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL,
    succeeded_at       TIMESTAMPTZ,
    -- at most one reversal order per top-up (there is no cancelled state, so every order is in force)
    CONSTRAINT reversal_order_topup_uq UNIQUE (topup_id),
    CONSTRAINT reversal_order_idempotency_uq UNIQUE (client_id, idempotency_key),
    CHECK ((status = 'SUCCEEDED') = (succeeded_at IS NOT NULL))
);

CREATE FUNCTION reversal_order_guard_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'SUCCEEDED' AND (NEW.status <> OLD.status OR NEW.amount <> OLD.amount) THEN
        RAISE EXCEPTION 'reversal_order % is SUCCEEDED and cannot change', OLD.id
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reversal_order_terminal_immutable
    BEFORE UPDATE ON reversal_order
    FOR EACH ROW EXECUTE FUNCTION reversal_order_guard_terminal();

-- A top-up is reversed by at most one posting, whatever the application does.
CREATE UNIQUE INDEX ledger_transaction_one_reversal_per_origin_uq
    ON ledger_transaction (origin_business_id) WHERE type = 'REVERSAL';

CREATE TABLE transfer_order (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_reference TEXT        NOT NULL UNIQUE,
    client_id          TEXT        NOT NULL,
    idempotency_key    TEXT        NOT NULL,
    from_wallet_id     BIGINT      NOT NULL REFERENCES wallet (account_id),
    to_wallet_id       BIGINT      NOT NULL REFERENCES wallet (account_id),
    amount             BIGINT      NOT NULL CHECK (amount > 0),
    currency           TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL,
    CONSTRAINT transfer_order_idempotency_uq UNIQUE (client_id, idempotency_key),
    CHECK (from_wallet_id <> to_wallet_id)
);

GRANT SELECT, INSERT, UPDATE ON reversal_order TO ${appRole};
GRANT SELECT, INSERT ON transfer_order TO ${appRole};
