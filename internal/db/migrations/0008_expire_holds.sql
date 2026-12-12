-- Expiry of stale holds (ADR 8). A hold left open past expires_at is
-- released back to the payer in a release journal, exactly like a void, and
-- the authorization is closed as expired.
ALTER TABLE authorizations DROP CONSTRAINT authorizations_status_check;
ALTER TABLE authorizations ADD CONSTRAINT authorizations_status_check
    CHECK (status IN ('authorized', 'rejected', 'captured', 'voided', 'expired'));

ALTER TABLE authorizations DROP CONSTRAINT authorizations_voided_has_release;
ALTER TABLE authorizations ADD CONSTRAINT authorizations_released_has_release
    CHECK ((status IN ('voided', 'expired')) = (release_journal_id IS NOT NULL));

ALTER TABLE authorizations DROP CONSTRAINT authorizations_closed_when_captured_or_voided;
ALTER TABLE authorizations ADD CONSTRAINT authorizations_closed_when_closed
    CHECK ((status IN ('captured', 'voided', 'expired')) = (closed_at IS NOT NULL));

-- The expirer looks for open holds past their expiry, oldest first.
CREATE INDEX authorizations_open_by_expiry ON authorizations (expires_at) WHERE status = 'authorized';
