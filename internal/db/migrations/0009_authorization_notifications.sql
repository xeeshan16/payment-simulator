-- Notifications for two-phase payments. An authorization event carries no
-- payment, so a notification references the payment, the authorization, or
-- both (a capture is a payment.completed event that carries its
-- authorization).
ALTER TABLE notifications ALTER COLUMN payment_id DROP NOT NULL;
ALTER TABLE notifications ADD COLUMN authorization_id UUID;
ALTER TABLE notifications ADD CONSTRAINT notifications_has_subject
    CHECK (num_nonnulls(payment_id, authorization_id) >= 1);
