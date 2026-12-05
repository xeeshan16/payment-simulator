-- A refund moves money back from a completed payment's recipient to its
-- payer as a journal of its own. The original payment and its ledger entries
-- are never changed; what is left to refund is derived from the refunds.
CREATE TABLE refunds (
    id             UUID PRIMARY KEY,
    payment_id     UUID        NOT NULL REFERENCES payments (id),
    amount         BIGINT      NOT NULL CHECK (amount > 0),
    currency       CHAR(3)     NOT NULL,
    reason         TEXT        NOT NULL DEFAULT '',
    status         TEXT        NOT NULL CHECK (status IN ('completed', 'rejected')),
    failure_reason TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX refunds_payment ON refunds (payment_id);

-- Refunds share the idempotency key namespace with payments. A key is bound
-- to at most one of the two.
ALTER TABLE idempotency_keys
    ADD COLUMN refund_id UUID REFERENCES refunds (id),
    ADD CONSTRAINT idempotency_keys_one_target CHECK (payment_id IS NULL OR refund_id IS NULL);
