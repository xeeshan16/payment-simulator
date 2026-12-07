# 7. Refunds are new journals; the original payment is never changed

**Status:** accepted

## Context

A completed payment may need to be returned in full or in part, possibly several times. The ledger could record this by editing the payment (a `refunded_amount` column, a `refunded` status, or deleting its entries), or by writing new records next to it.

## Decision

A refund is a row in `refunds` that references the payment, plus a journal of its own (`journal_id` = refund id) that debits the payment's recipient and credits its payer. The payment row and its ledger entries are never updated or deleted. How much is left to refund is derived: the payment's amount minus the sum of its *completed* refunds.

- `RefundPayment` locks the payment row (`SELECT … FOR UPDATE`) before reading that sum, so concurrent refunds of one payment are decided one at a time and can never together exceed it. It then locks both accounts in id order, as a transfer does (ADR 2). Only refunds lock payment rows, and always before account rows, so this adds no lock cycle.
- Refunds use the same idempotency keys as payments (ADR 1): one namespace, the same TTL and wait timeout. `idempotency_keys.refund_id` binds a key to a refund, and a check constraint keeps a key bound to at most one payment or refund. Refund request hashes are prefixed, so reusing a payment's key for a refund is a key reuse (`422`).
- Refunding a rejected payment, an unknown payment, or more than is left is the caller's mistake: an error, nothing written, key not consumed.
- A recipient who can no longer cover the refund is a decided outcome, as in ADR 4: the refund is recorded as `rejected` with `insufficient_funds`, has no ledger entries, does not count against what is left, and is replayed on retry.
- Every refund outcome gets one outbox event, `refund.completed` or `refund.rejected`, carrying the original payment and the refund. It is keyed by the payment id, so consumers see a payment and its refunds on one partition, in order.

## Consequences

- The ledger stays append-only: a payment's history is its own journal followed by its refunds' journals, and the existing invariants (journals balance, cached balances match the ledger) cover refunds without change. New invariants check that completed refunds never exceed their payment, rejected refunds have no entries, and only completed payments have refunds.
- Reading a payment's refundable amount costs a sum over its refunds rather than a column read; `refunds_payment` indexes it, and a payment has few refunds.
- Refunds of one payment serialize on its row. That is the intended contention point and is short: one sum, two account locks and a few inserts.
- Consumers that only know `payment.*` events ignore refund events until they are taught them; the sample notifications consumer handles both refund outcomes.
