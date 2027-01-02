# Measured evidence

This is the historical verification archive for `topup-ledger`. Every figure below comes from an
actual run against real PostgreSQL (and real Kafka for the scenarios that involve Kafka, rather than
every drill requiring Kafka).

- **Current CI gate (117 checks)**: `./scripts/drill.sh` runs all **53** fault drills below
  (`M1`–`M7` drill groups), with each drill verified by all **28** global audit invariants in
  [invariants.md](invariants.md). In addition, `.github/workflows/drill.yml` runs **64** targeted
  regression tests via ten dedicated regression scripts (reconciliation batching, outbox
  Phases 1, 2A, 2B, and 2C, consumer DB-fault fail-closed recovery, deadlock barrier regressions,
  manual-resolution, channel-callback HMAC-SHA256 verification, and `/api/ops/**` operator Bearer
  authentication; see [performance.md](performance.md)), for **117** checks in total.
- **Re-running locally**: run `./scripts/drill.sh` (or `./scripts/drill.sh m1` … `m7`); results are
  written to `drill-results/` (not committed).
- **Historical audit-count note**: early milestone sections below preserve their original run logs
  (for example, `9 checks` in M1 before later invariants were added). All 53 drills in the current
  codebase run the full **28-check** global audit.

## Environment check

| Check | Result |
|---|---|
| Docker / Compose | Docker 29.10.0, Compose v5.8.0 |
| Real PostgreSQL starts, creates a table, reads and writes | Passed, `postgres:16.6` |
| Real Kafka starts, produces and consumes one message | Passed, `apache/kafka:3.9.0` |

## Versions

Java 21 (Temurin, container `maven:3.9.9-eclipse-temurin-21`), Spring Boot 3.4.1, PostgreSQL 16.6,
Kafka broker 3.9.0 (`apache/kafka:3.9.0`), Kafka client 3.8.1, Spring Kafka 3.3.1,
Flyway 10.20.1, JUnit Jupiter 5.11.4, Maven 3.9.9.

## M1 — top-up and double-entry ledger

Command: `./scripts/drill.sh m1` — exit code `0`. 13 drills passed, 0 failed; global audit passed
after each drill (9 checks).

| Drill | Proves |
|---|---|
| `m1-01-client-timeout-then-retry` | Client times out, retries with the same key: one order, one posting |
| `m1-02-concurrent-same-key` | Same key concurrently: `409 REQUEST_IN_PROGRESS` while the first runs; 8-thread burst creates one order |
| `m1-03-same-key-different-amount` | Same key, different amount: `422 IDEMPOTENCY_KEY_REUSED` |
| `m1-04-duplicate-channel-confirmation` | 5 sequential and 8 concurrent identical confirmations: one posting, one outbox event |
| `m1-05-channel-accepted-response-lost` | Channel accepted, response lost: inquiry recovers, no resend, one posting |
| `m1-06-channel-never-received-request` | Channel never got the request: explicit "no such order", one resend, one posting |
| `m1-07-late-original-resend-first` | Resend arrives before the late original: the channel holds one order, same transaction ID |
| `m1-08-resend-budget-survives-restart` | Resend counter continues after an application restart; exhausted → `PENDING` + manual handling |
| `m1-09-first-confirmation-amount-mismatch` | Wrong amount on first confirmation: no posting, `PENDING`, one `CHANNEL_CONFLICT` for three deliveries |
| `m1-10-contradictory-result-after-terminal` | Contradictions after a terminal state: order row, entries and balance unchanged; one exception per distinct conflict |
| `m1-11-app-account-cannot-change-entries` | Application account's `UPDATE` / `DELETE` / `TRUNCATE` on entries fail; constraint backstops |
| `m1-12-confirmation-transaction-is-atomic` | Crash inside the confirmation transaction: state, entries, balance, outbox all rolled back; redelivery posts once |
| `m1-13-inquiry-failure-keeps-pending` | Failed and unanswered inquiries keep the order `PENDING` |

Application account against a posted entry (from `m1-11`, verbatim database answers):

```
app UPDATE ledger_entry         SQLSTATE 42501: ERROR: permission denied for table ledger_entry
app DELETE ledger_entry         SQLSTATE 42501: ERROR: permission denied for table ledger_entry
app TRUNCATE ledger_entry       SQLSTATE 42501: ERROR: permission denied for table ledger_entry
app DROP TRIGGER                SQLSTATE 42501: ERROR: must be owner of relation ledger_entry
owner UPDATE ledger_entry       SQLSTATE 23001: ERROR: ledger_entry is append-only: UPDATE is not allowed
owner DELETE ledger_entry       SQLSTATE 23001: ERROR: ledger_entry is append-only: DELETE is not allowed
```

## M2 — full reversal and wallet-to-wallet transfer

Command: `./scripts/drill.sh m2` — exit code `0`. 7 drills passed, 0 failed; global audit passed
after each drill (15 checks).

| Drill | Proves |
|---|---|
| `m2-01-duplicate-reversal-refunds-once` | Replay with the same key, a second key (`409 REVERSAL_ALREADY_EXISTS`), an operator retry and 8 racing requests: one reversal order, one reversing posting |
| `m2-02-reversal-insufficient-funds` | Balance 400 < 1000: `PENDING_INSUFFICIENT_FUNDS`, no entries, one exception record; three retries while short change nothing and add no exception; after funds return, retry posts once and a further retry is a no-op |
| `m2-03-only-succeeded-topups-are-reversible` | `PENDING` and `FAILED` top-ups: `422 TOPUP_NOT_REVERSIBLE`, nothing written |
| `m2-04-concurrent-transfers-do-not-overdraw` | 10 concurrent transfers of 300 against a balance of 1000: exactly 3 succeed, 7 get `422 INSUFFICIENT_FUNDS` |
| `m2-05-opposing-transfers-no-deadlock` | 60 A→B and 60 B→A transfers on 16 threads: all 120 succeed, exact balances, PostgreSQL deadlock counter unchanged |
| `m2-06-failure-writing-second-wallet-rolls-back` | Crash at `transfer.writing-second-wallet`: both balances, the order, the entries and the outbox events are absent; retry with the same key transfers once |
| `m2-07-transfer-idempotency-and-rejections` | Same key replays; changed amount is `422 IDEMPOTENCY_KEY_REUSED`; insufficient funds writes nothing |

## M3 — event delivery and recovery

Command: `./scripts/drill.sh m3` — exit code `0`. 5 drills passed, 0 failed; global audit passed
after each drill (18 checks). Real PostgreSQL 16.6 and real Kafka (`apache/kafka:3.9.0`, KRaft,
client library 3.8.1). The full run `./scripts/drill.sh` (M1–M3, 25 drills) also exits `0`.

| Drill | Proves |
|---|---|
| `m3-01-committed-but-not-published` | Process stops after the commit and, separately, crashes after claiming but before sending: after restart (and claim expiry) the event is sent; one delivery, one activity line |
| `m3-02-kafka-acked-sent-not-written` | Crash after the Kafka acknowledgement: the row stays `CLAIMED`, is resent after expiry; 2 deliveries, 1 activity line |
| `m3-03-concurrent-takeover-rejects-stale-writeback` | Worker A held before writing `SENT`, claim expires, worker B re-claims: A's write-back updates 0 rows (`CLAIM_LOST`), the row keeps B's token and expiry; B's write-back is accepted; 2 deliveries, 1 activity line |
| `m3-04-five-failures-then-manual-replay` | Broker address unreachable (real send failures): 4 retries with 1s/2s/4s/8s backoff on the injected clock, 5th failure → `NEEDS_MANUAL_REPLAY`, listed by the operator query, not sent automatically after Kafka returns; operator replay → sent (with a crash and resend on the way): 2 deliveries, 1 activity line; second replay `409` |
| `m3-05-duplicate-late-out-of-order-messages` | 5 events produced in reverse order three times with unreadable records in between, originals delivered last: 4 deliveries and 1 activity line per event, feed total equals the ledger balance, feed in business order |

Extract from `m3-03` (measured):

```
- row while B holds the claim: {status=CLAIMED, attempts=2, claim_token=3d3f60dc-..., claim_expires_at=2030-03-10 11:34:18.0}
- worker A outcome: CLAIM_LOST (SENT write-back affected 0 rows)
- final outbox row: [{status=SENT, attempts=2, claim_token=null, sent_at=2030-03-10 11:33:18.0}]
global audit: PASS (18/18 checks)
```

## M4 — reconciliation and tracing

Command: `./scripts/drill.sh m4` — exit code `0`. 12 drills passed, 0 failed; global audit passed
after each drill (21 checks). Real PostgreSQL 16.6; `m4-10` also uses the real Kafka. The full run
`./scripts/drill.sh` (M1–M4, 37 drills) also exits `0`. On the final code each of `./scripts/drill.sh m1`, `m2`, `m3`,
`m4` and the full run was executed separately; all five exit `0` (13, 7, 5, 12 and 37 drills).

| Drill | Proves |
|---|---|
| `m4-01-matrix-before-cutoff` | All 35 cells (7 internal states × 5 file situations) judged before the cutoff; with the ready marker but D+1 not over, a rejudge changes nothing; ledger fingerprint unchanged |
| `m4-02-matrix-after-cutoff` | D+1 over without the ready marker is still before the cutoff; after the marker, a rejudge gives the after-cutoff cells; a corrected file imported after the cutoff gives the same 35 cells as first judgments |
| `m4-03-manifest-mismatch-rejects-whole-file` | Manifest count +1 and manifest total +5: batch `REJECTED`, 0 judgments, 0 stored lines, rejudge `409`; a consistent file is then accepted |
| `m4-04-duplicate-in-file-one-primary-judgment` | One reference written 3 times: one `DUPLICATE` judgment, 3 original lines kept, not touched by a rejudge |
| `m4-05-callback-after-midnight-belongs-to-previous-day` | Channel completes at 23:55 UTC on D, callback arrives 00:10 on D+1: `MATCHED` in the D batch, no judgment in the D+1 batch |
| `m4-06-rejudge-after-ready-marker-and-cutoff` | Rejudge of the same batch: `TIMING_PENDING` → `CHANNEL_RECORD_MISSING`, `STALE_PENDING`, `INTERNAL_ORDER_MISSING`; batches and judgments unchanged in number, exactly 3 history rows; a second rejudge adds nothing; tracking closes an item without changing it |
| `m4-07-late-posting-then-rejudge-becomes-matched` | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` / `CHANNEL_ONLY` → after the late callback and a rejudge the same judgment row is `MATCHED` / `BOTH`, one history row; reconciliation itself posted nothing |
| `m4-08-same-file-again-and-correction-file` | Same file again: `200`, same batch, nothing new; corrected file: new batch, old one `SUPERSEDED` with judgments, lines and history untouched, rejudge of the old batch `409` |
| `m4-09-reversed-and-conflicted-orders-are-matched-with-notes` | Reversed top-up, top-up with a contradictory callback, and one with both: all `MATCHED`, with `INTERNALLY_REVERSED` / `CHANNEL_CONFLICT_ON_RECORD` notes |
| `m4-10-one-business-id-traces-the-whole-chain` | One `merchant_reference` found in the idempotent request, order, entries, outbox events, Kafka message headers (read straight from the topic), wallet activity and the reconciliation judgment, returned by one trace call |
| `m4-11-order-moves-to-next-day-and-is-matched-there` | Order created on D stays `PENDING` (`TIMING_PENDING` in the D batch); the channel completes it on D+1. Rejudge of D: `NO_LONGER_APPLICABLE`, closed, one history row. Import of D+1 (file has the record): the same `merchant_reference` is `MATCHED` / `BOTH` there |
| `m4-12-next-day-imported-first-and-channel-omits-the-order` | Same start, but D+1 is imported before the late confirmation and its file omits the order (no judgment in D+1 at that time). After the confirmation: rejudge of D → `NO_LONGER_APPLICABLE`; after the D+1 ready marker and cutoff, rejudge of D+1 adds the primary judgment `CHANNEL_RECORD_MISSING` / `INTERNAL_ONLY` with one history row (`NONE` → `CHANNEL_RECORD_MISSING`); no new batch; a second rejudge adds nothing |

The matrix drills also assert the note `INTERNAL_STATUS_FAILED` on `FAILED × amount differs` and
`FAILED × txn id differs` (measured: `AMOUNT_MISMATCH [INTERNAL_STATUS_FAILED]`,
`TXN_ID_MISMATCH [INTERNAL_STATUS_FAILED]`).

Extract from `m4-12` (measured):

```
judgment history in batch 6: [{old_type=TIMING_PENDING, new_type=NO_LONGER_APPLICABLE, old_direction=INTERNAL_ONLY, new_direction=INTERNAL_ONLY, reason=rejudge: the internal order is no longer an open item of this settlement day (FAILED, or now owned by another day)}]
judgment history in batch 7: [{old_type=NONE, new_type=CHANNEL_RECORD_MISSING, old_direction=NONE, new_direction=INTERNAL_ONLY, reason=rejudge: the internal order is owned by this settlement day by the current facts and had no judgment in this batch; readyMarkerReceived=true, cutoffPassed=true, internalStatus=SUCCEEDED}]
primary judgments of the order across batches:
  {settlement_day=2030-04-02, batch_id=6, judgment_type=NO_LONGER_APPLICABLE,   direction=INTERNAL_ONLY, tracking_status=CLOSED}
  {settlement_day=2030-04-03, batch_id=7, judgment_type=CHANNEL_RECORD_MISSING, direction=INTERNAL_ONLY, tracking_status=OPEN}
global audit: PASS (21/21 checks)
```

Extract from `m4-10` (measured; IDs shortened):

```
Kafka records with header business_id=TP-eeef4708-...:
  {partition=0, offset=0, key=1, headers={event_id=7bc09bcb-..., event_type=TOPUP_SUCCEEDED, business_id=TP-eeef4708-...}}
  {partition=0, offset=1, key=1, headers={event_id=1b74fa6b-..., event_type=TOPUP_REVERSED,  business_id=TP-eeef4708-...}}
business ID across tables: {orders=1, entries=2, outbox_events=2, activity_lines=2, file_lines=1, judgments=1}
global audit: PASS (21/21 checks)
```

The measured matrix (what each cell actually produced) is in the `m4-01` and `m4-02` result files
under `drill-results/m4/` after a run; the expected matrix is in
[reconciliation-matrix.md](reconciliation-matrix.md).

## M5 — handling differences under internal control

Command: `./scripts/drill.sh m5` — exit code `0`. 11 drills passed, 0 failed; global audit passed
after each drill (28 checks: the 21 earlier ones plus 7 for case handling and the writer role).
Full run `./scripts/drill.sh` on the same commit: exit code `0`, 48 drills passed (M1 13, M2 7, M3 5,
M4 12, M5 11), 0 failed. The M4 figures above (21 checks) are the ones measured when M4 was delivered;
the same 12 M4 drills now run unchanged against the 28-check audit and the reconciliation role.

| Drill | Proves |
|---|---|
| `m5-01-recon-role-cannot-touch-the-ledger` | `ledger_recon_app`, connected directly: 20 statements against entries, wallets, postings, orders, outbox and activity all fail with `SQLSTATE 42501`; the catalog lists `SELECT` only on the 11 ledger tables; ledger content unchanged |
| `m5-02-app-role-cannot-write-reconciliation-or-cases` | `ledger_app`, connected directly: 17 statements against batch, file line, judgment, judgment history, ready marker, case and case history all fail with `SQLSTATE 42501`; the catalog lists no privilege |
| `m5-03-m4-import-and-rejudge-run-as-recon-role` | M4 import and M4 rejudge over HTTP: every row they wrote is stamped `ledger_recon_app` by trigger; a forged value is overwritten; the application's two pools are `ledger_app` and `ledger_recon_app` |
| `m5-04-case-actions-run-as-recon-role-history-append-only` | Claim, note, proposal, reject, approve, reopen over HTTP: all history rows stamped `ledger_recon_app`; forged values overwritten; no column default; history refuses UPDATE / DELETE / TRUNCATE even from the table owner |
| `m5-05-stale-version-and-concurrent-operators-get-409` | Two operators on the same version at the same instant (claim/claim and approve/reject): one `200`, one `409 CASE_VERSION_CONFLICT`, nothing overwritten |
| `m5-06-path-a-...` | Path A: proposal before the posting; inquiry job posts; rejudge -> `MATCHED` v2; case stays `PENDING_APPROVAL`; approve `409 PROPOSAL_STALE`; reject; propose again on v2; self-approval `403`; other operator approves |
| `m5-07-path-b-...` | Path B for `AMOUNT_MISMATCH` and `INTERNAL_ORDER_MISSING`: external voucher, reject, second operator becomes maker (cannot approve, first operator can), judgment unchanged, ledger content unchanged, reopen with reason and second four-eye close, each approval keeps its own binding |
| `m5-08-two-lines-...` | `MATCHED` at import has no case; unclaimed `NO_LONGER_APPLICABLE` is `SYSTEM_CLOSED` without conclusion or checker; `TIMING_PENDING` can be read and claimed but not closed |
| `m5-09-repeat-import-and-unchanged-rejudge-...` | Same file again and rejudge without new facts: case row, proposal, version and history identical |
| `m5-10-closed-case-reopened-by-system-...` | Closed case whose judgment becomes `STATUS_CONFLICT`: `SYSTEM_REOPENED`; one that becomes `MATCHED`: stays closed |
| `m5-11-transition-guards` | Every transition outside the state diagram, missing operator header, empty reasons and the M4 tracking marker on a handled case are refused |

Extracts (measured, verbatim from the result files):

```
m5-01  UPDATE wallet.balance=SQLSTATE 42501: ERROR: permission denied for table wallet
m5-01  INSERT ledger_entry=SQLSTATE 42501: ERROR: permission denied for table ledger_entry
m5-01  UPDATE ledger_entry=SQLSTATE 42501: ERROR: permission denied for table ledger_entry
m5-01  DELETE ledger_entry=SQLSTATE 42501: ERROR: permission denied for table ledger_entry
m5-02  INSERT recon_batch=SQLSTATE 42501: ERROR: permission denied for table recon_batch
m5-02  UPDATE recon_judgment=SQLSTATE 42501: ERROR: permission denied for table recon_judgment
m5-02  UPDATE recon_case (close it directly)=SQLSTATE 42501: ERROR: permission denied for table recon_case
m5-02  INSERT recon_case_history=SQLSTATE 42501: ERROR: permission denied for table recon_case_history
m5-03  rows written by the import transaction: [{tbl=recon_batch, id=3, executed_db_role=ledger_recon_app}, {tbl=recon_case, id=3, executed_db_role=ledger_recon_app}, {tbl=recon_case_history, id=14, executed_db_role=ledger_recon_app}, {tbl=recon_judgment, id=3, executed_db_role=ledger_recon_app}, {tbl=recon_judgment, id=4, executed_db_role=ledger_recon_app}]
m5-03  rows written by the rejudge transaction: [{tbl=recon_batch, id=3, ..., executed_db_role=ledger_recon_app}, {tbl=recon_judgment, id=3, new_type=MATCHED, new_version=2, executed_db_role=ledger_recon_app}, {tbl=recon_judgment_history, id=1, old_type=CHANNEL_SUCCESS_INTERNAL_NOT_POSTED, new_type=MATCHED, new_version=2, executed_db_role=ledger_recon_app}]
m5-04  stamp returned by PostgreSQL for forged role values: {history insert as ledger_recon_app claiming 'ledger_app'=ledger_recon_app, history insert as ledger_recon_app claiming 'postgres'=ledger_recon_app, history insert as table owner claiming 'ledger_recon_app'=ledger_migrator, case update as ledger_recon_app claiming 'ledger_app'=ledger_recon_app}
m5-04  owner UPDATE recon_case_history=SQLSTATE 23001: ERROR: recon_case_history is append-only: UPDATE is not allowed
m5-05  concurrent claim answers: [409 {"code":"CASE_VERSION_CONFLICT","message":"The case was changed by someone else: expected version 1, current version 2"}, 200 {...}]
m5-06  approval of the stale proposal: 409 {"code":"PROPOSAL_STALE","message":"The technical judgment changed after the proposal was made (proposal on judgment version 1, now 2). Reject the proposal; it has to be made again on the current facts"}
m5-06  self approval: 403 {"code":"SELF_APPROVAL_FORBIDDEN","message":"The maker of a proposal cannot approve it; another operator has to"}
m5-08  proposal to close a TIMING_PENDING difference: 409 {"code":"TIMING_PENDING_NOT_CLOSABLE","message":"The judgment is TIMING_PENDING: the cutoff has not passed, so the difference cannot be closed manually. Rejudge after the cutoff"}
global audit: PASS (28/28 checks)
```

## M6 — observability and a real Kafka outage

Command: `./scripts/drill.sh m6` — exit code `0`. 4 drills passed, 0 failed; global audit passed after
each drill (28 checks).
Full run `./scripts/drill.sh` on the same commit: exit code `0`, 52 drills passed (M1 13, M2 7, M3 5,
M4 12, M5 11, M6 4), 0 failed, global audit passed.

| Drill | Proves |
|---|---|
| `m6-01-outbox-metrics-cover-every-unsent-state` | Three events go through `PENDING` 3 -> `CLAIMED` 3 -> `NEEDS_MANUAL_REPLAY` 3; in each state the unsent total is 3 and the oldest age follows the injected clock (0, 45, 106, 7306 s); after replay and delivery every figure is 0 |
| `m6-02-reconciliation-metrics-by-judgment-type-and-case-status` | Unresolved cases per judgment type and case status equal a direct count in PostgreSQL; a four-eye close and a system close each take one case out; the oldest age follows the injected clock |
| `m6-03-trace-one-merchant-reference-end-to-end` | One call returns the idempotent request, the order with its inquiry state, 2 entries, the outbox row with its attempt, the Kafka consumption, 2 judgments (two batches) with history, and the case with its 7 history rows; the timeline is in time order and has all 12 stages; no stored response body, payload or credential in the answer |
| `m6-04-kafka-broker-stopped-ledger-keeps-posting-then-recovers` | The real broker container is stopped (`exited`, connect fails); 3 top-ups are confirmed and posted; backlog age grows 0 -> 30 -> 90 -> 210 s with 2 of 5 attempts used; after `docker start` the same 3 event IDs are `SENT` on attempt 3, all backlog figures are 0, and each event ID has exactly 1 activity line |

Extracts from `m6-04` (measured, verbatim from the result file; long lines shortened with `...`):

```
Kafka during the outage: {container state (Docker engine)=exited, TCP connect to kafka:9092=SocketTimeoutException: Connect timed out, topic metadata reachable=false}
what the outage did not stop: [{merchant_reference=TP-0d205e76-..., order_status=SUCCEEDED, amount=1500, entries=2, debit_minus_credit=0, event_id=1d3f2f43-92dd-426c-9e81-19841c112ccd, outbox_status=PENDING, attempts=0, posting_tx=2468, outbox_tx=2468, order_tx=2468, entries_same_tx=1}, ...]
event IDs of this scenario: [1d3f2f43-92dd-426c-9e81-19841c112ccd, bdf3c788-fed6-4168-aa06-65d8ce9776f0, 34d60b02-4539-411f-bc95-d3405f6434ce]
metrics outage, t+0:      "outbox_pending_count":3,"outbox_claimed_count":0,"outbox_needs_manual_replay_count":0,"outbox_unsent_total_count":3,"outbox_oldest_unsent_age_seconds":0
metrics outage, t+30 s:   "outbox_pending_count":3,...,"outbox_unsent_total_count":3,"outbox_oldest_unsent_age_seconds":30
metrics outage, relay waiting for Kafka: "outbox_pending_count":0,"outbox_claimed_count":3,...,"outbox_unsent_total_count":3,"outbox_oldest_unsent_age_seconds":30
relay run: [1d3f2f43-... RETRY_SCHEDULED attempt=1 (ExecutionException: org.springframework.kafka.core.KafkaProducerException: Failed to send), ...]
metrics outage, t+90 s:   ...,"outbox_unsent_total_count":3,"outbox_oldest_unsent_age_seconds":90
relay run: [1d3f2f43-... RETRY_SCHEDULED attempt=2 (...), ...]
metrics outage, t+210 s:  "outbox_pending_count":3,"outbox_claimed_count":0,"outbox_needs_manual_replay_count":0,"outbox_unsent_total_count":3,"outbox_oldest_unsent_age_seconds":210
Kafka after the restart: {container state (Docker engine)=running, topic metadata reachable=true}
outbox rows after recovery: [{event_id=1d3f2f43-..., status=SENT, attempts=3, replay_count=0, ...}, {event_id=bdf3c788-..., status=SENT, attempts=3, replay_count=0, ...}, {event_id=34d60b02-..., status=SENT, attempts=3, replay_count=0, ...}]
metrics after recovery:   "outbox_pending_count":0,"outbox_claimed_count":0,"outbox_needs_manual_replay_count":0,"outbox_unsent_total_count":0,"outbox_oldest_unsent_age_seconds":0
per event ID after recovery: [{event_id=1d3f2f43-92dd-426c-9e81-19841c112ccd, status=SENT, activity_lines=1, deliveries=1}, {event_id=bdf3c788-fed6-4168-aa06-65d8ce9776f0, status=SENT, activity_lines=1, deliveries=1}, {event_id=34d60b02-4539-411f-bc95-d3405f6434ce, status=SENT, activity_lines=1, deliveries=1}]
global audit: PASS (28/28 checks)
```

The IDs and transaction numbers differ on every run; the full output of a run is in
`drill-results/m6/`.

## M7 — read-only console

Command: `./scripts/drill.sh m7` — exit code `0`. 1 drill passed, 0 failed; global audit passed
(28 checks).
Full run `./scripts/drill.sh` on the same commit: exit code `0`, 53 drills passed (M1 13, M2 7, M3 5,
M4 12, M5 11, M6 4, M7 1), 0 failed, global audit passed.

| Drill | Proves |
|---|---|
| `m7-01-console-reads-everything-and-changes-nothing` | Data first: a top-up whose callback is lost is confirmed and posted by the inquiry job while the real Kafka broker container is stopped, delivered by the next automatic attempt after the broker is started, consumed once; its difference is claimed, proposed, hit by a stale-proposal `409`, rejected, proposed again and approved by a second operator; an amount mismatch is closed with an external voucher by two people. Then the drill waits until nothing is pending (outbox, consumer group lag 0 on every partition, inquiry job, requests, other database sessions), snapshots the full content of all 20 tables of the `public` schema (every column, ordered by primary key), reads `/console.html` and every `GET` the page uses, checks 200, the page's own content (one file, `GET` only, no form, no external asset), the timeline stages, the absence of credentials, payloads and tokens, `405` for other methods, and snapshots again: every table is identical, and the target case's status, version, conclusion and 7 history rows are compared separately and are unchanged. |

Extracts from `m7-01` (measured, from the result file; long lines shortened with `...`):

```text
background work before the snapshot: {outbox_pending=0, outbox_claimed=0, outbox_manual_replay=0, sent_but_not_consumed=0, orders_waiting_for_inquiry=0, requests_in_flight=0, database_sessions_not_idle=0}
Kafka consumer group lag before the snapshot: {partition 0 (end 3)=0, partition 1 (end 0)=0, partition 2 (end 0)=0}
GET answers: {/console.html=200 (24462 chars), /api/ops/metrics=200 (466 chars), /api/console/wallets=200 (165 chars), /api/console/ledger-entries=200 (1760 chars), /api/console/ledger-entries?walletId=1=200 (1760 chars), /api/console/wallet-activity=200 (891 chars), /api/console/wallet-activity?walletId=1=200 (891 chars), /api/ops/reconciliation/batches=200 (405 chars), /api/ops/reconciliation/batches/1/judgments=200 (2155 chars), /api/ops/reconciliation/cases=200 (1976 chars), /api/ops/reconciliation/cases/1=200 (4636 chars), /api/ops/reconciliation/cases/2=200 (2698 chars), /api/console/references=200 (986 chars), /api/ops/trace/TP-493fdc4a-eb2a-4712-936e-25efe64d387c=200 (12778 chars), /api/ops/trace/TP-190f52f4-a9b0-48b3-9103-bf1dbe182629=200 (9024 chars)}
timeline stages of X, in order: REQUEST > REQUEST > ORDER > RECON_JUDGED > CASE > CASE > CASE > INQUIRY > CONFIRMATION > POSTING > OUTBOX_WRITTEN > OUTBOX_ATTEMPT > OUTBOX_SENT > CONSUMED > RECON_REJUDGED > CASE > CASE > CASE > CASE
non-GET requests: {POST /api/console/wallets=405, PUT /api/console/wallets=405, DELETE /api/console/wallets=405, PATCH /api/console/wallets=405, POST /api/console/ledger-entries=405, PUT /api/console/ ...
snapshot 2 vs snapshot 1: account=2 rows sha256 6cd9d309c7fa5d95... = snapshot 1, consumed_event=3 rows sha256 e0067742a82061e7... = snapshot 1, exception_record=0 rows sha256 e3b0c44298fc1c14... = snapshot 1, flyway_schema_history=5 rows sha256 de228a55416e6610... = snapshot 1, idempotency_record=3 rows sha256 11b8da3dd637813b... = snapshot 1, ledger_entry=6 rows sha256 f82f86f567bd641a... = snapshot 1, ledger_transaction=3 rows sha256 6544cda9734576c6... = snapshot 1, outbox_event=3 rows sha256 2c4d9aa2d05d7c3d... = snapshot 1, recon_batch=1 rows sha256 7618d210c3e5c355... = snapshot 1, recon_case=3 rows sha256 d6412d5d8c16a554... = snapshot 1, recon_case_history=12 rows sha256 b5767c73fe9363ac... = snapshot 1, recon_file_line=3 rows sha256 9114a2643035c3e6... = snapshot 1, recon_judgment=3 rows sha256 bdd57fe464f5cb8a... = snapshot 1, recon_judgment_history=1 rows sha256 d46f4cae74837bd7... = snapshot 1, reversal_order=0 rows sha256 e3b0c44298fc1c14... = snapshot 1, settlement_ready=0 rows sha256 e3b0c44298fc1c14... = snapshot 1, topup_order=3 rows sha256 11ccf93bc621cad0... = snapshot 1, transfer_order=0 rows sha256 e3b0c44298fc1c14... = snapshot 1, wallet=1 rows sha256 6c94986467874580... = snapshot 1, wallet_activity=3 rows sha256 54c00e435032165b... = snapshot 1
target case before: {id=1, judgment_id=1, case_status=RESOLVED_CLOSED, version=6, claimed_by=operator-a, maker_id=operator-a, proposal_judgment_version=2, proposal_classification=INTERNAL_POSTING_COMPLETED, proposal_evidence_ref=TP-493fdc4a-eb2a-4712-936e-25efe64d387c, proposal_conclusion=posted by the inquiry job; delivered, proposed_at=2030-03-15 10:16:01.0, resolution_maker_id=operator-a, checker_id=operator-b, approved_judgment_version=2, resolution_classification=INTERNAL_POSTING_COMPLETED, resolution_evidence_ref=TP-493fdc4a-eb2a-4712-936e-25efe64d387c, resolution_conclusion=posted by the inquiry job; delivered, resolved_at=2030-03-15 10:16:01.0, opened_at=2030-03-15 10:10:00.0, updated_at=2030-03-15 10:16:01.0, executed_db_role=ledger_recon_app}
target case after: {id=1, judgment_id=1, case_status=RESOLVED_CLOSED, version=6, claimed_by=operator-a, maker_id=operator-a, proposal_judgment_version=2, proposal_classification=INTERNAL_POSTING_COMPLETED, proposal_evidence_ref=TP-493fdc4a-eb2a-4712-936e-25efe64d387c, proposal_conclusion=posted by the inquiry job; delivered, proposed_at=2030-03-15 10:16:01.0, resolution_maker_id=operator-a, checker_id=operator-b, approved_judgment_version=2, resolution_classification=INTERNAL_POSTING_COMPLETED, resolution_evidence_ref=TP-493fdc4a-eb2a-4712-936e-25efe64d387c, resolution_conclusion=posted by the inquiry job; delivered, resolved_at=2030-03-15 10:16:01.0, opened_at=2030-03-15 10:10:00.0, updated_at=2030-03-15 10:16:01.0, executed_db_role=ledger_recon_app}
global audit: PASS (28/28 checks)
```

The IDs and digests differ on every run; the full output of a run is in `drill-results/m7/`.
The page was also opened once in Chrome against `./scripts/up.sh` data to look at the rendering;
that viewing is not an automated check.
