# Global audit invariants

Invariants are accounting and state properties that must hold true regardless of retries,
concurrency, crashes, or broker outages. After **every** drill finishes, `topup-ledger` runs an
independent SQL audit directly against PostgreSQL, bypassing application code, and fails the drill if
any of the 28 checks below is violated.

A balanced ledger alone is not enough (wrong accounts or postings for unsettled orders would still
balance), so the audit verifies balances, account directions, cardinalities, event projections, and
internal-control records together.

Source: [GlobalLedgerAudit.java](../drills/src/test/java/io/topupledger/drills/support/GlobalLedgerAudit.java).

## 1. Funds and ledger entries

| Check | Meaning |
|---|---|
| `TX_BALANCED` | Every ledger transaction has equal debit and credit totals |
| `TX_HAS_ENTRIES` | Every ledger transaction has exactly one debit and one credit line |
| `WALLET_BALANCE_MATCHES_ENTRIES` | Each wallet's balance column equals credits minus debits recomputed from its entries |
| `NO_NEGATIVE_BALANCE` | No wallet balance is negative |
| `NO_DUPLICATE_POSTING` | No `(type, business_id)` is posted more than once |
| `KNOWN_TRANSACTION_TYPES` | Only posting types of implemented business operations exist |

## 2. Business orders and postings

| Check | Meaning |
|---|---|
| `SUCCEEDED_TOPUP_POSTED_ONCE` | Every `SUCCEEDED` top-up has exactly one original posting |
| `UNSETTLED_TOPUP_NOT_POSTED` | `PENDING` and `FAILED` top-ups have no top-up posting |
| `TOPUP_POSTING_ACCOUNTS` | A top-up posting debits the order's channel clearing account and credits the order's wallet, with the order amount |
| `SUCCEEDED_REVERSAL_POSTED_ONCE` | Every `SUCCEEDED` reversal has exactly one reversing posting |
| `PENDING_REVERSAL_NOT_POSTED` | A reversal waiting for funds has no posting |
| `ONE_REVERSAL_PER_TOPUP` | No top-up is reversed by more than one posting |
| `REVERSAL_POSTING_ACCOUNTS` | A reversal posting debits the original top-up's wallet and credits its channel clearing account with the full top-up amount, and belongs to a `SUCCEEDED` reversal of a `SUCCEEDED` top-up |
| `TRANSFER_POSTED_ONCE` | Every transfer order has exactly one posting |
| `TRANSFER_POSTING_ACCOUNTS` | A transfer posting debits the order's source wallet and credits its destination wallet with the order amount |

## 3. Event consistency

| Check | Meaning |
|---|---|
| `OUTBOX_EVENTS_MATCH_POSTINGS` | Every posting has exactly its outbox events (top-up 1, reversal 1, transfer 2); no outbox event exists without a posting |
| `EVENT_APPLIED_AT_MOST_ONCE` | Every `event_id` appears at most once in `wallet_activity`; every de-duplication record has exactly one activity line |
| `WALLET_ACTIVITY_MATCHES_OUTBOX` | Every activity line is the effect of an existing outbox event: same wallet, type, business ID and signed amount |

## 4. Reconciliation and internal control

| Check | Meaning |
|---|---|
| `RECON_ONE_PRIMARY_JUDGMENT` | A batch has at most one primary judgment per `(channel, merchant_reference)`; rejected batches have no judgments and no stored lines |
| `RECON_BATCH_CHAIN` | At most one batch per channel and day is in force; a superseded batch points at the later batch that replaced it, and that batch points back |
| `RECON_HISTORY_MATCHES_JUDGMENT` | The latest history row of a judgment ends in its current type, direction and notes; every history row records a real change (a judgment added by a rejudge has one row with old type `NONE`) |
| `CASE_RESOLVED_HAS_CONCLUSION_AND_APPROVAL` | Every manually closed case (`RESOLVED_CLOSED`) has a non-empty conclusion, and its latest approval row carries the same maker, checker, judgment version and conclusion. Judgments `MATCHED` at import (no case) and system-closed cases are not subject to this |
| `CASE_APPROVAL_FOUR_EYES` | Every approval row ever written has `checker_id <> maker_id`, was written by that checker, and its maker is the author of the proposal it approved (judged per approval, not against the case's current maker) |
| `CASE_APPROVAL_VERSION_MATCHES_JUDGMENT` | For every approval, the approved judgment version equals the version of the approved proposal and the version that the judgment's own history shows was in force at that moment |
| `CASE_NO_TIMING_PENDING_APPROVED` | No proposal or approval was recorded while the judgment was `TIMING_PENDING`, and no `RESOLVED_CLOSED` case has a `TIMING_PENDING` judgment |
| `CASE_STATUS_MATCHES_HISTORY` | The case history is an unbroken chain ending in the case's current status and version; every operator action raised the version by exactly one |
| `CASE_SYSTEM_CLOSE_ONLY_UNCLAIMED_AND_SETTLED` | A system-closed case has a `MATCHED` / `NO_LONGER_APPLICABLE` judgment and no operator action; every difference has a case; a judgment `MATCHED` at import has none |
| `RECON_ROWS_WRITTEN_BY_RECON_ROLE` | Every row in the five audited reconciliation and case tables (`recon_batch`, `recon_judgment`, `recon_judgment_history`, `recon_case`, `recon_case_history`) carries the trigger-stamped role `ledger_recon_app` |
