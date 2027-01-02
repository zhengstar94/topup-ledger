# Data model

Schema covering migrations `V1`–`V7` (source of truth: `ledger-app/src/main/resources/db/migration`).

Amounts are integers in the minor unit of one configured currency (`ledger.currency`, default USD)
stored as `BIGINT` / `long` everywhere. Timestamps are `TIMESTAMPTZ` in UTC.

**Diagram legend**:
- `PK` = primary key, `FK` = foreign key, `UK` = single-column unique constraint (composite unique
  constraints and partial unique indexes are listed in the tables below).
- Edge labels explicitly distinguish enforced PostgreSQL foreign keys (`FK`) from logical
  associations without database foreign keys (`logical, no FK`). Diagrams show selected key/status
  columns rather than the full DDL.

## 1. Core ledger and orders

For example, when a 15.00 USD top-up succeeds, one `topup_order` moves to `SUCCEEDED`, one
`ledger_transaction` (`type = 'TOPUP'`, `business_id = merchant_reference`) is created with two
balanced `ledger_entry` lines (debit `CHANNEL_CLEARING`, credit `CUSTOMER_WALLET`), and
`wallet.balance` increases by `1500` in the same PostgreSQL transaction.

Each order table maps to its own posting type in `ledger_transaction` via `(type, business_id)`. A
single `ledger_transaction` row corresponds to **one** order type (`TOPUP` → `merchant_reference`,
`REVERSAL` → `reversal_reference`, `TRANSFER` → `transfer_reference`), not all three at once.

```mermaid
erDiagram
    account {
        bigint id PK
        text type
    }
    wallet {
        bigint account_id PK,FK
        bigint balance
    }
    ledger_transaction {
        bigint id PK
        text type
        text business_id
    }
    ledger_entry {
        bigint id PK
        bigint transaction_id FK
        bigint account_id FK
    }
    topup_order {
        bigint id PK
        bigint wallet_id FK
        text status
    }
    reversal_order {
        bigint id PK
        bigint topup_id FK,UK
        bigint wallet_id FK
    }
    transfer_order {
        bigint id PK
        bigint from_wallet_id FK
        bigint to_wallet_id FK
    }

    account ||--o| wallet : "account_id (FK)"
    account ||--o{ ledger_entry : "account_id (FK)"
    ledger_transaction ||--|{ ledger_entry : "transaction_id (FK)"
    wallet ||--o{ topup_order : "wallet_id (FK)"
    topup_order ||--o| reversal_order : "topup_id (FK)"
    wallet ||--o{ reversal_order : "wallet_id (FK)"
    wallet ||--o{ transfer_order : "from_wallet_id (FK)"
    wallet ||--o{ transfer_order : "to_wallet_id (FK)"
    topup_order ||..o| ledger_transaction : "(TOPUP, merchant_ref) (logical, no FK)"
    reversal_order ||..o| ledger_transaction : "(REVERSAL, reversal_ref) (logical, no FK)"
    transfer_order ||..o| ledger_transaction : "(TRANSFER, transfer_ref) (logical, no FK)"
```

### Ledger tables

| Table | Purpose | Key constraints |
|---|---|---|
| `account` | Chart of accounts: `CHANNEL_CLEARING` (asset, one per channel) and `CUSTOMER_WALLET` (liability, one per wallet) | Partial unique index on `(channel) WHERE type = 'CHANNEL_CLEARING'` |
| `wallet` | Available balance of a customer wallet, updated in the same transaction as its entries | PK/FK `account_id -> account(id)`, `CHECK (balance >= 0)` |
| `ledger_transaction` | One business posting | Composite `UNIQUE (type, business_id)`; partial unique index on `(origin_business_id) WHERE type = 'REVERSAL'` |
| `ledger_entry` | Debit / credit lines, append-only | `UNIQUE (transaction_id, line_no)`, `amount > 0`, deferred trigger: debits = credits per transaction |

Posting rules (a `PENDING` top-up posts nothing until a definite success):

| Business | Debit | Credit |
|---|---|---|
| Top-up succeeded | `CHANNEL_CLEARING` | `CUSTOMER_WALLET` |
| Full reversal succeeded | `CUSTOMER_WALLET` | `CHANNEL_CLEARING` |
| Wallet transfer | source wallet | destination wallet |

### Orders, idempotency, and exceptions

| Table | Purpose | Key constraints |
|---|---|---|
| `idempotency_record` | One row per `(client_id, idempotency_key)` with request hash, state (`PROCESSING` / `COMPLETED`), lease, and stored response | Composite `UNIQUE (client_id, idempotency_key)`; no automatic expiry |
| `topup_order` | Top-up order and recovery bookkeeping (`needs_inquiry`, `last_inquiry_at`, `last_inquiry_result`, `resend_count`, `needs_manual_handling`, `channel_completed_at`, `confirmation_received_at`) | Composite `UNIQUE (channel, merchant_reference)`, composite `UNIQUE (client_id, idempotency_key)`, partial index on `PENDING`, trigger: terminal `status` and `amount` cannot change |
| `reversal_order` | Full reversal of a `SUCCEEDED` top-up (`SUCCEEDED` or `PENDING_INSUFFICIENT_FUNDS`, retry count) | `UNIQUE (topup_id)`, `UNIQUE (reversal_reference)`, composite `UNIQUE (client_id, idempotency_key)`, trigger: succeeded `status` and `amount` cannot change |
| `transfer_order` | Wallet-to-wallet transfer | `UNIQUE (transfer_reference)`, composite `UNIQUE (client_id, idempotency_key)`, `CHECK (from_wallet_id <> to_wallet_id)` |
| `exception_record` | Recorded anomalies such as `CHANNEL_CONFLICT` | Composite `UNIQUE (type, business_id, fingerprint)` |
| `topup_manual_resolution` | `V7` Maker-Checker manual resolution proposals for `needs_manual_handling` top-ups (`PENDING_APPROVAL` / `APPROVED` / `REJECTED` / `SUPERSEDED_BY_CHANNEL`), storing system-collected channel evidence and nanosecond-exact `evidence_completed_at_raw` | Partial unique index `UNIQUE (topup_id) WHERE status = 'PENDING_APPROVAL'`; `CHECK (checker_id <> maker_id)`; `BEFORE UPDATE` trigger locks immutable fields and terminal states; `executed_db_role` trigger (`ledger_recon_app` `SELECT`-only) |
| `topup_manual_resolution_history` | `V7` append-only audit trail for manual resolution proposals (`PROPOSED`, `APPROVED`, `REJECTED`, `SUPERSEDED_BY_CHANNEL`) | `BEFORE UPDATE/DELETE/TRUNCATE` reject triggers; `executed_db_role` trigger (`ledger_app` `SELECT, INSERT`; `ledger_recon_app` `SELECT`-only) |

## 2. Event delivery and read model

Each committed posting writes its `outbox_event` rows in the same PostgreSQL transaction: a top-up
writes **1** event (matched by `business_id`), a reversal writes **1** event carrying the original
top-up's reference (matching `ledger_transaction.origin_business_id`), and a wallet transfer writes
**2** events, one per wallet, matched by `business_id`. After Kafka delivery, the consumer records
each applied `event_id` in `consumed_event` and writes `wallet_activity` in one transaction so
duplicates are absorbed without altering balances.

```mermaid
erDiagram
    ledger_transaction {
        bigint id PK
        text type
        text business_id
        text origin_business_id
    }
    outbox_event {
        bigint id PK
        uuid event_id UK
        text business_id
        text status
    }
    consumed_event {
        uuid event_id PK
        int delivery_count
    }
    wallet_activity {
        bigint id PK
        uuid event_id FK,UK
        bigint wallet_id
    }
    wallet {
        bigint account_id PK,FK
        bigint balance
    }

    ledger_transaction ||..|{ outbox_event : "business_id or origin_business_id (1 or 2 events, no FK)"
    outbox_event ||..o| consumed_event : "event_id via Kafka (logical, no FK)"
    consumed_event ||--o| wallet_activity : "event_id (FK)"
    wallet ||..o{ wallet_activity : "wallet_id (logical, no FK)"
```

| Table | Purpose | Key constraints & indexes |
|---|---|---|
| `outbox_event` | Events written in the same transaction as the ledger change (1 for top-up, 1 for reversal, 2 for transfer): status `PENDING` / `CLAIMED` / `SENT` / `NEEDS_MANUAL_REPLAY`, `claim_token`, `claim_expires_at`, `attempts`, `next_attempt_at`, `replay_count` | `UNIQUE (event_id)`; `outbox_event_due_idx` on `(status, next_attempt_at)`; `V6` active partial index `outbox_event_active_id_idx` on `(id) WHERE status IN ('PENDING', 'CLAIMED')` |
| `consumed_event` | Consumer de-duplication: one row per applied `event_id`, first Kafka position, delivery count | PK `event_id` |
| `wallet_activity` | Wallet activity read model written by the consumer in the same transaction as `consumed_event` | FK `event_id -> consumed_event(event_id)`, `UNIQUE (event_id)`, indexes on `(wallet_id, event_seq)` and `(business_id)` |

## 3. Reconciliation and case handling

Each imported settlement file becomes a `recon_batch` with verbatim `recon_file_line` rows and one
technical `recon_judgment` per `(channel, merchant_reference)`. Every non-`MATCHED` judgment opens a
separate `recon_case` with its own append-only audit trail (`recon_case_history`), keeping technical
facts and manual investigation cleanly separated.

```mermaid
erDiagram
    settlement_ready {
        text channel PK
        date settlement_day PK
    }
    recon_batch {
        bigint id PK
        text status
    }
    recon_file_line {
        bigint id PK
        bigint batch_id FK
    }
    topup_order {
        bigint id PK
        text channel
        text merchant_reference
    }
    recon_judgment {
        bigint id PK
        bigint batch_id FK
        text judgment_type
    }
    recon_judgment_history {
        bigint id PK
        bigint judgment_id FK
    }
    recon_case {
        bigint id PK
        bigint judgment_id FK,UK
        text case_status
    }
    recon_case_history {
        bigint id PK
        bigint case_id FK
        bigint judgment_id FK
    }

    settlement_ready |o..o{ recon_batch : "(channel, day) (logical, no FK)"
    recon_batch ||--o{ recon_file_line : "batch_id (FK)"
    recon_batch ||--o{ recon_judgment : "batch_id (FK)"
    topup_order |o..o{ recon_judgment : "(channel, merchant_ref) (logical, no FK)"
    recon_judgment ||--o{ recon_judgment_history : "judgment_id (FK)"
    recon_judgment ||--o| recon_case : "judgment_id (FK)"
    recon_case ||--o{ recon_case_history : "case_id (FK)"
    recon_judgment ||--o{ recon_case_history : "judgment_id (FK)"
```

| Table | Purpose | Key constraints |
|---|---|---|
| `settlement_ready` | Channel ready marker for a UTC settlement day, once received | PK `(channel, settlement_day)` |
| `recon_batch` | Imported settlement file: hash, revision, manifest/actual count and total, raw text, status `ACTIVE` / `SUPERSEDED` / `REJECTED`, self-referencing `supersedes_batch_id` / `superseded_by_batch_id` FKs | Composite `UNIQUE (channel, settlement_day, file_hash)`; partial unique index: one `ACTIVE` batch per `(channel, settlement_day)` |
| `recon_file_line` | Every data line of an accepted file, verbatim (duplicates included) | Composite `UNIQUE (batch_id, line_no)`; `ledger_recon_app` has `SELECT, INSERT` only |
| `recon_judgment` | Primary technical judgment: type, direction, notes, JSON detail, tracking status/note, and `judgment_version` (starts at 1, +1 per real rejudge change) | Composite `UNIQUE (batch_id, channel, merchant_reference)`, `CHECK (judgment_version >= 1)` |
| `recon_judgment_history` | Append-only history of real judgment changes (`new_version`, `event_seq` shared with case history; rejudge-added rows record old type/direction as `NONE`) | Append-only triggers (`UPDATE` / `DELETE` / `TRUNCATE` rejected); `SELECT, INSERT` only |
| `recon_case` | Manual investigation case opened when a judgment records a difference (non-`MATCHED`): `case_status`, optimistic-lock `version`, pending proposal (`maker_id`, `proposal_judgment_version`, classification, evidence, conclusion), and last approval (`resolution_maker_id`, `checker_id`, `approved_judgment_version`, conclusion). If a later rejudge changes the judgment to `MATCHED`, the case row is retained (closed automatically if unclaimed, or kept in manual handling if already claimed). | `UNIQUE (judgment_id)`; `CHECK`: `RESOLVED_CLOSED` requires non-empty conclusion and `checker_id <> resolution_maker_id` |
| `recon_case_history` | Append-only audit trail of every case action, actor, reason/proposal details, judgment version, case version, and approval `(maker_id, checker_id, approved_judgment_version)` | Append-only triggers; `SELECT, INSERT` only; `CHECK`: approval requires `maker <> checker`, reject/reopen require a reason |

Notes:
- Settlement day ownership: a confirmed `topup_order` belongs to the UTC day of `channel_completed_at` (from the channel), whereas an unconfirmed `PENDING` order belongs to the UTC day of its creation (`created_at`). `confirmation_received_at` (local receipt time) is stored separately and is not used for settlement day ownership.
- `executed_db_role` on `recon_batch`, `recon_judgment`, `recon_judgment_history`, `recon_case`, and `recon_case_history` is stamped by a trigger to `current_user`; it has no default and cannot be chosen by the caller.

## 4. Database accounts and privileges

| Account | Used by | Rights |
|---|---|---|
| `ledger_migrator` | Flyway only | Owns every business table |
| `ledger_app` | Transactions: top-up, reversal, transfer, outbox, consumer | Owns nothing. `SELECT, INSERT` on `ledger_entry`; minimal required rights elsewhere; **no privilege** on reconciliation and case tables |
| `ledger_recon_app` | Reconciliation (import, rejudge, tracking) and case handling | Owns nothing. `SELECT` only on the 11 granted ledger business tables (`account`, `wallet`, `ledger_transaction`, `ledger_entry`, `topup_order`, `exception_record`, `outbox_event`, `reversal_order`, `transfer_order`, `consumed_event`, `wallet_activity`), with **no privilege** on `idempotency_record`; `SELECT, INSERT, UPDATE` on `recon_batch`, `recon_judgment`, `recon_case`; `SELECT, INSERT` on `settlement_ready`, `recon_file_line`, `recon_judgment_history`, `recon_case_history` |

On top of the missing privileges, triggers reject `UPDATE` and `DELETE` on `ledger_entry`. The
accurate statement is: **the application account cannot modify or delete entries**. A database
administrator can still do anything, for example by dropping a trigger.
