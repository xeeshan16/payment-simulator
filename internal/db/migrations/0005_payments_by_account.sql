-- Keyset pagination of an account's payments: one index per side of a
-- payment, in the listing's (created_at, id) descending order, so each page
-- is a short range scan with no sort.
CREATE INDEX payments_from_account_created ON payments (from_account, created_at DESC, id DESC);
CREATE INDEX payments_to_account_created ON payments (to_account, created_at DESC, id DESC);
