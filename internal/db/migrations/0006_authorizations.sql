-- Two-phase payments (ADR 8). An authorization holds funds by moving them
-- from the payer to the currency's holding account in a journal of its own,
-- so held money stays on the ledger and is no longer spendable by the payer.
ALTER TABLE accounts DROP CONSTRAINT accounts_kind_check;
ALTER TABLE accounts ADD CONSTRAINT accounts_kind_check CHECK (kind IN ('customer', 'funding', 'holding'));

-- One holding account per currency. It is not exempt from
-- customer_balance_non_negative: it only ever holds what authorizations put
-- in it.
CREATE UNIQUE INDEX accounts_one_holding_per_currency ON accounts (currency) WHERE kind = 'holding';

CREATE TABLE authorizations (
    id             UUID PRIMARY KEY,
    from_account   UUID        NOT NULL REFERENCES accounts (id),
    to_account     UUID        NOT NULL REFERENCES accounts (id),
    amount         BIGINT      NOT NULL CHECK (amount > 0),
    currency       CHAR(3)     NOT NULL,
    reference      TEXT        NOT NULL DEFAULT '',
    status         TEXT        NOT NULL CONSTRAINT authorizations_status_check
                               CHECK (status IN ('authorized', 'rejected')),
    failure_reason TEXT,
    -- Set only on a hold; a rejected authorization holds nothing.
    expires_at     TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account <> to_account)
);

-- Authorizations share the idempotency key namespace with payments and
-- refunds. A key is bound to at most one of the three.
ALTER TABLE idempotency_keys ADD COLUMN authorization_id UUID REFERENCES authorizations (id);
ALTER TABLE idempotency_keys DROP CONSTRAINT idempotency_keys_one_target;
ALTER TABLE idempotency_keys ADD CONSTRAINT idempotency_keys_one_target
    CHECK (num_nonnulls(payment_id, refund_id, authorization_id) <= 1);
