# 8. Two-phase holds move funds into a per-currency holding account

**Status:** accepted

## Context

A two-phase payment first authorizes an amount, holding the payer's funds, and later captures it to the payee or voids it. While the hold is open the payer must not be able to spend the held money, and the ledger must still say where every minor unit is.

One option is to leave the money in the payer's account and track holds beside it: the spendable amount becomes the balance minus the sum of open holds, and every transfer and refund has to compute and check that instead of the balance. The other is to move the held money out of the payer's account when it is held, so the balance is already what the payer can spend.

## Decision

Held money moves on the ledger. Each currency has one system account of kind `holding`, created on first use like the funding account. An authorization is a row in `authorizations` plus, when it holds funds, a journal of its own (`journal_id` = authorization id) that debits the payer and credits the holding account.

- `AuthorizePayment` locks both customer accounts in id order, as a transfer does (ADR 2), then the holding account. Customer accounts are always locked before system accounts, so this adds no lock cycle.
- A payer who cannot cover the amount is a decided outcome (ADR 4): the authorization is recorded as `rejected` with `insufficient_funds`, has no ledger entries, holds nothing and has no expiry. Unknown accounts and currency mismatches are the caller's mistake: an error, nothing written.
- Authorizations use the same idempotency keys as payments and refunds (ADR 1). `idempotency_keys.authorization_id` binds a key to an authorization, the one-target check now covers all three columns, and authorization request hashes are prefixed so a payment's key cannot be replayed as an authorization.
- A hold expires `AuthorizationTTL` (7 days) after it is created; `expires_at` is stored on the row.
- Every authorization outcome gets one outbox event, `authorization.approved` or `authorization.rejected`, carrying the authorization and keyed by its id. No payment exists yet, so these events have no `payment` field.
- Capture will move the held amount from the holding account to the payee and record a completed payment; void and expiry will move it back to the payer. Neither changes the authorization's original journal.

## Consequences

- Transfers and refunds need no change: they already check the payer's balance, which excludes held money. The existing invariants (journals balance, cached balances match the ledger, each currency sums to zero, customer balances are never negative) cover holds as they are. New invariants check that each holding account equals the sum of its currency's open authorizations, that rejected authorizations have no entries, and that each authorization has one outbox event.
- An account's balance is its spendable amount, not its total including holds. Showing both will need the open holds summed per account.
- Every hold in a currency updates the same holding account row, so holds in one currency are serialized on it, as opening balances are on the funding account. Transfers and refunds never touch it. If holds become a hot path the holding account can be sharded per currency without changing the model.
