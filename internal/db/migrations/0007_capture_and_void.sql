-- Second phase of two-phase payments (ADR 8). Capture moves the held amount
-- from the holding account to the payee and records a completed payment;
-- void moves it back to the payer in a release journal. Either one closes
-- the authorization, and neither touches its original hold journal.
ALTER TABLE authorizations DROP CONSTRAINT authorizations_status_check;
ALTER TABLE authorizations ADD CONSTRAINT authorizations_status_check
    CHECK (status IN ('authorized', 'rejected', 'captured', 'voided'));

ALTER TABLE authorizations
    -- The payment a capture created. Its journal id is the payment id.
    ADD COLUMN payment_id         UUID UNIQUE REFERENCES payments (id),
    -- The journal that returned a voided hold to the payer.
    ADD COLUMN release_journal_id UUID UNIQUE,
    ADD COLUMN closed_at          TIMESTAMPTZ,
    ADD CONSTRAINT authorizations_captured_has_payment
        CHECK ((status = 'captured') = (payment_id IS NOT NULL)),
    ADD CONSTRAINT authorizations_voided_has_release
        CHECK ((status = 'voided') = (release_journal_id IS NOT NULL)),
    ADD CONSTRAINT authorizations_closed_when_captured_or_voided
        CHECK ((status IN ('captured', 'voided')) = (closed_at IS NOT NULL));
