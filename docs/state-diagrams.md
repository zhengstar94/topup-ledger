# State diagrams

This document defines the state machines behind `topup-ledger`: how a top-up moves from request to
finality, how unanswered channel calls recover, how reversals avoid negative balances, how outbox
events survive broker outages, and how reconciliation separates technical facts from manual
case handling.

## 1. Top-up order

A top-up starts in `PENDING` while waiting for a definite answer from the payment channel. Ledger
entries are posted only on a confirmed success with a matching amount, and a definite failure ends
without posting. Timeouts or uncertain responses never fail an order; they leave it `PENDING` for
recovery. Once an order reaches a terminal state (`SUCCEEDED` or `FAILED`), later duplicate or
contradictory callbacks cannot change the posted ledger result.

```mermaid
stateDiagram-v2
    [*] --> PENDING: order stored
    PENDING --> PENDING: timeout / inquiry / mismatch
    PENDING --> SUCCEEDED: matching success
    PENDING --> FAILED: definite failure
    SUCCEEDED --> SUCCEEDED: duplicate or contradiction
    FAILED --> FAILED: duplicate or contradiction
    SUCCEEDED --> [*]
    FAILED --> [*]
```

Transition rules:
- `[*] → PENDING`: order persisted and committed first, then the channel is called over HTTP.
- `PENDING → PENDING`: timeout, no answer, inconclusive inquiry, controlled resend, or amount
  mismatch (amount mismatch records `CHANNEL_CONFLICT` without posting).
- `PENDING → SUCCEEDED`: definite channel success with matching amount updates order state, writes
  double-entry lines, updates wallet balance, and inserts the outbox event in **one** transaction.
- `PENDING → FAILED`: definite channel failure ends the order with no ledger entries.
- Terminal self-loops (`SUCCEEDED` / `FAILED`): a repeated identical result is a no-op; a
  contradictory notification records `CHANNEL_CONFLICT` only and never alters posted state.

## 2. Recovery of an unanswered order

When the initial channel call times out or returns no answer, the system cannot guess whether the
channel received it. Blindly failing could lose a paid order, while blindly creating a new reference
could double-charge. A background inquiry job queries the channel by `(channel, merchant_reference)`
and only resends with the **original** reference when the channel explicitly reports no such order,
up to the configured resend limit (default 3).

```mermaid
flowchart TD
    A[PENDING, needs inquiry] --> B{inquiry by channel + merchant_reference}
    B -->|accepted / processing| A
    B -->|inquiry error or inconclusive| A
    B -->|terminal result| C[confirmation handling]
    B -->|explicit: no such order| D{resend_count < 3?}
    D -->|yes| E[resend with original reference<br/>resend_count + 1, persisted] --> A
    D -->|no| F[stay PENDING<br/>needs_manual_handling = true]
```

## 3. Reversal order

A full reversal reverses a previously `SUCCEEDED` top-up within the internal ledger (not a channel
refund) without allowing a wallet balance to go negative. If the wallet has enough funds, the
reversal succeeds immediately and posts the reversing entries in one transaction. If the funds have
already been spent, the reversal waits in `PENDING_INSUFFICIENT_FUNDS` without posting entries until
an operator retries after balance is available.

```mermaid
stateDiagram-v2
    [*] --> SUCCEEDED: balance >= amount
    [*] --> PENDING_INSUFFICIENT_FUNDS: balance < amount
    PENDING_INSUFFICIENT_FUNDS --> PENDING_INSUFFICIENT_FUNDS: retry, balance < amount
    PENDING_INSUFFICIENT_FUNDS --> SUCCEEDED: retry, balance >= amount
    SUCCEEDED --> SUCCEEDED: retry (no-op)
    SUCCEEDED --> [*]
```

Transition rules:
- `balance >= amount` (initial request or operator retry): commits reversal state, reversing
  entries, wallet balance update, and outbox event in one transaction.
- `balance < amount`: writes no ledger entries; records one exception record on first attempt
  (subsequent retries while still short write no duplicate exception record).
- Only a `SUCCEEDED` top-up can be reversed, and a top-up has at most one reversal order
  (`UNIQUE (topup_id)`), backed by at most one reversing posting
  (`UNIQUE (origin_business_id) WHERE type = 'REVERSAL'`).

## 4. Outbox event

After a ledger transaction commits, its outbox event must reach Kafka without blocking core money
movement during network or broker outages. Workers claim events under a time-bounded lease
(`claim_token`), retry failures with backoff up to the automatic attempt limit (default 5), and park
exhausted events in `NEEDS_MANUAL_REPLAY` until an operator explicitly replays them with the same
`event_id`.

```mermaid
stateDiagram-v2
    [*] --> PENDING: business tx commits
    PENDING --> CLAIMED: relay claims
    CLAIMED --> SENT: Kafka ACK + token match
    CLAIMED --> PENDING: send failed, attempts < 5
    CLAIMED --> CLAIMED: lease expired, attempts < 5
    CLAIMED --> NEEDS_MANUAL_REPLAY: exhausted (attempts = 5)
    NEEDS_MANUAL_REPLAY --> PENDING: operator replay
    SENT --> [*]
```

Transition rules:
- `PENDING → CLAIMED` and `CLAIMED → CLAIMED` (after lease expiry): assign a fresh `claim_token`,
  lease expiry (default 60s), and increment `attempts`.
- Send-result write-backs (`CLAIMED → SENT`, retry `PENDING`, or send-failure
  `NEEDS_MANUAL_REPLAY`) are fenced by `WHERE id = ? AND claim_token = ? AND status = 'CLAIMED'`;
  a stale token updates nothing.
- `CLAIMED → PENDING`: exponential backoff (`1s * 2^(n-1)`) before the next attempt.
- `CLAIMED → NEEDS_MANUAL_REPLAY`: triggered when the 5th send attempt fails (fenced by
  `claim_token`), or when a 5th claim's lease expires (parked by locking expired candidate rows
  that have reached the attempt limit, rather than by `claim_token` fencing).
- `NEEDS_MANUAL_REPLAY → PENDING`: operator replay resets attempts while preserving the original
  `event_id`.

## 5. Reconciliation: two separate lines

When a channel settlement file disagrees with internal records, the system deliberately separates
**what the facts show** (technical judgment) from **how operators handle it** (manual case). Only
settlement file imports or explicit rejudges can change a technical judgment; operators can only
advance the investigation case and can never rewrite the ledger or overwrite technical facts.

### Main judgment transitions (`recon_judgment.judgment_type`)

`judgment_version` starts at `1` on import and increments by `1` on every real judgment change. The
table below summarizes the 13 main transitions across initial import and explicit rejudge (a rejudge
may also keep the same judgment type while updating direction/notes, or add judgments for orders
newly owned by the day; for complete rules, see
[reconciliation-matrix.md](reconciliation-matrix.md)):

| # | From | Trigger / condition | To |
|---|---|---|---|
| 1 | *(new)* | Import: channel file and internal ledger match | `MATCHED` |
| 2 | *(new)* | Import: single-sided record before cutoff | `TIMING_PENDING` |
| 3 | *(new)* | Import: channel reports success, internal order not yet posted | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` |
| 4 | *(new)* | Import: internal `PENDING` order still unresolved after cutoff | `STALE_PENDING` |
| 5 | *(new)* | Import: concrete mismatch (e.g., `AMOUNT_MISMATCH`, `INTERNAL_ORDER_MISSING`, `CHANNEL_RECORD_MISSING`, `STATUS_CONFLICT`, `DUPLICATE`) | Specific difference type |
| 6 | `TIMING_PENDING` | Rejudge: facts now match | `MATCHED` |
| 7 | `TIMING_PENDING` | Rejudge: originally internal-only (no channel file line), and the order is now owned by another settlement day or `FAILED` | `NO_LONGER_APPLICABLE` |
| 8 | `TIMING_PENDING` | Rejudge: cutoff passed and mismatch confirmed (e.g., `INTERNAL_ORDER_MISSING`, `CHANNEL_RECORD_MISSING`) | Specific difference type |
| 9 | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` | Rejudge: internal ledger has since posted a matching success | `MATCHED` |
| 10 | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` | Rejudge: internal order settled to another mismatch (e.g., `STATUS_CONFLICT`, `AMOUNT_MISMATCH`) | Specific difference type |
| 11 | `STALE_PENDING` | Rejudge: internal order settled and now matches | `MATCHED` |
| 12 | `STALE_PENDING` | Rejudge: originally internal-only (no channel file line), and the order is now owned by another settlement day or `FAILED` | `NO_LONGER_APPLICABLE` |
| 13 | `STALE_PENDING` | Rejudge: order resolved into another mismatch (e.g., `STATUS_CONFLICT`, `AMOUNT_MISMATCH`, `CHANNEL_RECORD_MISSING`) | Specific difference type |

### Manual case handling (`recon_case.case_status`)

Every non-`MATCHED` judgment opens a case tracked with an optimistic-lock `version` (a judgment that
imports as `MATCHED` has no case). An unclaimed case whose judgment later rejudges to `MATCHED` or
`NO_LONGER_APPLICABLE` closes automatically (`SYSTEM_CLOSED`). Once claimed, closing the case
manually requires one operator (maker) to propose a resolution and a different operator (checker) to
approve it on the current `judgment_version`.

```mermaid
stateDiagram-v2
    [*] --> OPEN: difference judged
    OPEN --> CLAIMED: claim
    OPEN --> SYSTEM_CLOSED: rejudge settled<br/>(unclaimed)
    CLAIMED --> INVESTIGATING: note
    INVESTIGATING --> INVESTIGATING: note
    REOPENED --> INVESTIGATING: note
    CLAIMED --> PENDING_APPROVAL: propose
    INVESTIGATING --> PENDING_APPROVAL: propose
    REOPENED --> PENDING_APPROVAL: propose
    PENDING_APPROVAL --> INVESTIGATING: reject
    PENDING_APPROVAL --> RESOLVED_CLOSED: approve
    RESOLVED_CLOSED --> REOPENED: reopen (manual)<br/>or new difference (system)
    SYSTEM_CLOSED --> [*]
```

Transition constraints:
- `OPEN → SYSTEM_CLOSED`: system closes only unclaimed cases whose judgment rejudges to `MATCHED`
  or `NO_LONGER_APPLICABLE`.
- `propose`: caller becomes `maker_id` and binds `proposal_judgment_version` to the current
  `judgment_version`.
- `approve`: requires `checker_id <> maker_id` and `judgment_version = proposal_judgment_version`
  inside one transaction holding the judgment row lock.
- `reject` and manual `reopen`: require a non-empty reason. System reopen triggers when a rejudge
  produces a new unresolved difference on a manually closed case.
- Not in the diagram because they change no status: a rejudge that changes the judgment of a case in
  `CLAIMED`, `INVESTIGATING`, `PENDING_APPROVAL` or `REOPENED` only appends a `SYSTEM_FACT_CHANGED`
  history row (status, proposal and `version` untouched).

Refused by the server:

| Attempt | Answer |
|---|---|
| Any write with an `expectedVersion` that is not the current `version` | `409 CASE_VERSION_CONFLICT` |
| A second proposal while one is `PENDING_APPROVAL` | `409 PROPOSAL_ALREADY_PENDING` |
| Approve by the maker of the pending proposal | `403 SELF_APPROVAL_FORBIDDEN` |
| Approve when the judgment changed after the proposal | `409 PROPOSAL_STALE` (reject, propose again, approve) |
| Proposal or approval while the judgment is `TIMING_PENDING` | `409 TIMING_PENDING_NOT_CLOSABLE` |
| Reject or reopen without a reason | `400 REASON_REQUIRED` |
| Any other transition | `409 INVALID_CASE_TRANSITION` |
| Updating the legacy judgment tracking marker while a case is in manual handling | `409 CASE_IN_MANUAL_HANDLING` |
