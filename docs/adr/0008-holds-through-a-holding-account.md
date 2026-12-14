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
- `CaptureAuthorization` moves the full held amount from the holding account to the payee and records a completed payment from the payer to the payee, whose journal (`journal_id` = payment id) debits the holding account and credits the payee. The payment lists on both accounts and refunds like a direct one. The capture is published as that payment's `payment.completed` event, keyed by the payment id so its refunds follow it on the same partition, with the captured authorization in the event's `authorization` field.
- `VoidAuthorization` moves the full held amount back to the payer in a release journal (`authorizations.release_journal_id`) and publishes `authorization.voided`, keyed by the authorization id.
- A background `HoldExpirer` releases holds still open past `expires_at` the same way as a void, closes them as `expired` and publishes `authorization.expired`, keyed by the authorization id. It picks expired holds oldest first in bounded batches, but releases each in a transaction of its own with the same locks as a void, in the same order, so it never holds several payers' locks at once out of id order. A hold captured or voided after it was picked is seen as closed under its row lock and left alone.
- Capture, void and expiry close the authorization (`captured`, `voided` or `expired`, with `closed_at`); none of them changes its original hold journal. Both lock the authorization row first, then the one customer account they credit, then the holding account, so a capture and a void of the same hold are decided one at a time and customer locks still come before system locks.
- Capture and void take no idempotency key: the authorization's state makes them idempotent. Repeating the call that closed a hold returns the closed authorization as a replay and moves nothing; the opposite call is refused (`ErrAuthorizationNotOpen`), as is either call on a rejected authorization. A hold past `expires_at` can no longer be captured (`ErrAuthorizationExpired`) but can still be voided until the expirer releases it; after that, both calls are refused (`ErrAuthorizationNotOpen`).
- Capture is of the full held amount. Partial capture would need the remainder released in the same step and is left out until something needs it.

## Consequences

- Transfers and refunds need no change: they already check the payer's balance, which excludes held money. The existing invariants (journals balance, cached balances match the ledger, each currency sums to zero, customer balances are never negative) cover holds as they are. New invariants check that each holding account equals the sum of its currency's open authorizations, that rejected authorizations have no entries, and that each authorization has one decision event (`authorization.approved` or `authorization.rejected`).
- An account's balance is its spendable amount, not its total including holds. Showing both will need the open holds summed per account.
- A capture's payment is not bound to an idempotency key, so the invariant that recent payments have a key excludes captures. Further invariants check that every captured authorization has a matching completed payment whose journal takes the held amount out of the holding account, that every void's or expiry's release journal returns it to the payer, that only voided authorizations have a void event and only expired ones an expiry event, and that no hold is expired before its `expires_at`.
- Capture events and void events land on different partitions (payment id and authorization id), so a consumer that needs an authorization's whole history in order has to read the authorization's id from the capture event's `authorization` field. The sample notifications consumer records that id on a capture's notifications, so a payer's "on hold" and "you sent" notifications can be joined even when they arrive out of order.
- Every hold in a currency updates the same holding account row, so holds in one currency are serialized on it, as opening balances are on the funding account. Transfers and refunds never touch it. If holds become a hot path the holding account can be sharded per currency without changing the model.
