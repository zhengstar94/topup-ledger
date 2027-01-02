# Architecture Decision Records (ADRs)

This document records the key architectural and correctness trade-offs behind `topup-ledger`—what
problem each decision addresses, what was chosen, why, and what cost was accepted.

| ADR | Topic |
|---|---|
| [ADR-1](#adr-1-modular-monolith) | Modular monolith + separate channel simulator |
| [ADR-2](#adr-2-double-entry-with-immutable-entries) | Double-entry ledger with immutable entries |
| [ADR-3](#adr-3-idempotency) | Request idempotency with lease takeover |
| [ADR-4](#adr-4-persist-first-call-second-controlled-resend) | Persist before external call + controlled resend |
| [ADR-5](#adr-5-lock-wallets-in-ascending-account-id-order) | Lock wallets in ascending account ID order |
| [ADR-6](#adr-6-outbox-with-claim-token-and-claim-expiry) | Transactional outbox with lease fencing |
| [ADR-7](#adr-7-reconciliation-matching-key) | Reconciliation matching key `(channel, merchant_reference)` |
| [ADR-8](#adr-8-cutoff-and-explicit-rejudging) | Cutoff rule and explicit rejudging |
| [ADR-9](#adr-9-a-separate-database-role-for-reconciliation-and-case-handling) | Separate PostgreSQL role for reconciliation and cases |
| [ADR-10](#adr-10-two-state-lines-maker-checker-and-fact-changes) | Two state lines, maker-checker, and stale proposals |
| [ADR-11](#adr-11-backlog-metrics-and-decoupling-posting-from-kafka) | Backlog metrics and decoupling posting from Kafka |
| [ADR-12](#adr-12-single-file-read-only-console) | Single-file read-only demonstration console |
| [ADR-13](#adr-13-channel-callback-hmac-sha256-verification-and-transport-clock-decoupling) | Channel callback HMAC-SHA256 verification and transport clock decoupling |
| [ADR-14](#adr-14-minimal-operator-bearer-authentication-and-identity-binding-for-ops-write-endpoints) | Minimal operator Bearer authentication and identity binding for ops write endpoints |

## ADR-1 Modular monolith

- **Problem**: Posting a top-up must update the order, double-entry lines, wallet balance, and
  outbox event atomically, while drills still need a real network boundary to the payment channel.
- **Decision**: Deploy one Spring Boot ledger application (`ledger-app`) organized by domain
  package, and keep only the simulated channel (`channel-sim`) as a separate HTTP process.
- **Why**: Splitting ledger, orders, and outbox into microservices would replace one ACID local
  transaction with distributed coordination without proving any additional correctness property.
- **Trade-off**: All domain packages share one JVM and deployment lifecycle (mitigated internally by
  separate PostgreSQL roles and connection pools in ADR-9).

## ADR-2 Double entry with immutable entries

- **Problem**: Updating a balance column alone makes silent corruption hard to detect and leaves no
  immutable accounting trail.
- **Decision**: Every posting writes balanced debit and credit lines to append-only `ledger_entry`
  (enforced by a deferred constraint trigger, `SELECT, INSERT`-only runtime grants, and
  `UPDATE`/`DELETE` rejection triggers). Corrections are new opposite postings. The `wallet.balance`
  column is updated in the same transaction for locking and overdraft checks.
- **Why**: Immutable entries give a verifiable source of truth while the balance column keeps
  overdraft checks fast; the global audit recomputes balances from entries independently and also
  verifies account direction and cardinality per business operation.
- **Trade-off**: Every money movement writes both transaction/entry rows and updates the wallet row;
  a DBA or table owner can still bypass triggers.

## ADR-3 Idempotency

- **Problem**: Client retries, network timeouts, and concurrent duplicate submissions must never
  post a payment twice.
- **Decision**: Enforce `UNIQUE (client_id, idempotency_key)` on `idempotency_record`, storing a
  request hash, lease, and final response inside the same transaction as the business write.

| Situation | Answer |
|---|---|
| Same key, same request, finished | Stored response is returned (`Idempotent-Replay: true`) |
| Same key, different request | `422 IDEMPOTENCY_KEY_REUSED` |
| Same key, first request still running | `409 REQUEST_IN_PROGRESS` |

- **Why**: Storing the response atomically with the business change guarantees replayability; lease
  expiry lets a retry recover if an in-flight worker crashes before committing; `UNIQUE (type,
  business_id)` on `ledger_transaction` acts as the final safeguard against double-posting.
- **Trade-off**: Idempotency records do not expire in v1, so the table grows without bound.

## ADR-4 Persist first, call second, controlled resend

- **Problem**: Holding a database transaction open across an external HTTP call risks pool
  exhaustion and leaves uncertain state when the channel times out.
- **Decision**: Commit the `PENDING` order before calling the channel with no transaction open. On
  timeout, leave the order `PENDING` for background inquiry. Resend only after an explicit "no such
  order" reply, reusing the original `merchant_reference` up to a persisted budget (default 3).
- **Why**: A durable `PENDING` order survives crashes and lost answers; reusing the original
  reference makes late originals harmless because the channel accepts `(channel, merchant_reference)`
  idempotently. Exhausting the resend budget flags `needs_manual_handling` rather than guessing
  `FAILED`.
- **Trade-off**: Uncertain orders remain `PENDING` until inquiry resolves them, a later channel
  confirmation arrives, or an operator closes them through the Maker-Checker manual-resolution
  workflow (system-collected channel evidence required; write endpoints bind operator identity from
  demo static Bearer tokens per ADR-14, still not production IAM).

## ADR-5 Lock wallets in ascending account ID order

- **Problem**: Concurrent opposing transfers (A → B and B → A) can deadlock if each transaction
  locks its source wallet first.
- **Decision**: Any transaction touching multiple wallets locks their `wallet` rows with
  `SELECT ... FOR NO KEY UPDATE` in ascending `account_id` order before reading balances.
- **Why**: A consistent global lock order prevents lock-order deadlocks between concurrent
  transactions operating on the same wallet rows (exercised by opposing-transfer drills).
- **Trade-off**: This prevents lock-order deadlocks on wallet rows specifically; it does not claim
  absolute deadlock immunity across unrelated tables or future access paths. The wallet row lock uses
  `FOR NO KEY UPDATE`, which still serializes balance updates and avoids the lock-upgrade deadlock
  with foreign-key `FOR KEY SHARE` (it does not claim every SQL path is deadlock-free).

## ADR-6 Outbox with claim token and claim expiry

- **Problem**: Events must not be lost if the process crashes between DB commit and Kafka send, and
  Kafka must not be called while holding database locks.
- **Decision**: Write `outbox_event` in the business transaction. `OutboxRelay` claims due batches
  in a short transaction (`FOR UPDATE SKIP LOCKED`, set-based claim with fresh `claim_token` and
  60s default lease), publishes synchronously to Kafka outside DB locks, and writes back
  conditionally on `(id, claim_token, status = 'CLAIMED')`—using bounded segmented `SENT`
  write-backs on healthy paths, immediate write-backs on failures and final attempts, and an active
  partial index on `(id) WHERE status IN ('PENDING', 'CLAIMED')` (see
  [performance.md](performance.md)).
- **Why**: Lease expiry recovers crashed workers while token fencing prevents stale workers from
  overwriting newer state. Sending inside the business transaction (locks across network, phantom
  events on rollback) and marking `SENT` before send (event loss on crash) were both rejected.
- **Trade-off**: A worker whose lease expired can still deliver a duplicate to Kafka; the consumer
  absorbs duplicates via `consumed_event` (`event_id` PK) in the same transaction as
  `wallet_activity` (at-least-once delivery + idempotent consumer, not exactly-once).

## ADR-7 Reconciliation matching key

- **Problem**: Settlement file rows must match internal orders reliably even when an order's
  acceptance response was lost and the ledger has no `channel_txn_id`.
- **Decision**: Match on `(channel, merchant_reference)`. Use `channel_txn_id` only as a cross-check
  (`TXN_ID_MISMATCH` when both sides have different values), and never include amount in the key.
  Repeated references within one file become one `DUPLICATE` judgment with all raw lines preserved.
- **Why**: `merchant_reference` is generated before the first channel call and exists in every state
  on both sides; rejecting line-picking on duplicates keeps file ambiguity visible.
- **Trade-off**: Duplicate lines in a file require investigation rather than automated selection.

## ADR-8 Cutoff and explicit rejudging

- **Problem**: Treating a missing counterparty record as immediately missing produces false alarms
  while files or callbacks are still in flight.
- **Decision**: Classify single-sided records as `TIMING_PENDING` until **both** the channel's ready
  marker for UTC day D has been received and UTC day D+1 has ended. Attribute confirmed orders by
  channel completion UTC date (not local receipt time). Re-evaluate batches only on explicit
  `rejudge`, reviewing only open types (`TIMING_PENDING`, `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED`,
  `STALE_PENDING`) while appending history. Corrected files create a new `ACTIVE` batch and mark the
  previous one `SUPERSEDED`.
- **Why**: Keeps historical beliefs auditable and prevents silent rewrites. When a late
  confirmation moves an internal-only order to another UTC day (or ends `FAILED`), rejudging the old
  batch marks it `NO_LONGER_APPLICABLE`, and rejudging the new day's batch scans and picks it up.
  Similarly, a `FAILED` order with a higher-priority mismatch keeps `INTERNAL_STATUS_FAILED` in its
  notes so the second finding is never hidden.
- **Trade-off**: Cross-day movement is not propagated automatically between batches—an operator must
  explicitly rejudge both batches.

## ADR-9 A separate database role for reconciliation and case handling

- **Problem**: "Reconciliation never writes the ledger" is weak if enforced only by code review.
- **Decision**: Run reconciliation and case handling on a dedicated connection pool and transaction
  manager as PostgreSQL role `ledger_recon_app`, which has `SELECT`-only privilege on ledger tables
  (no privilege on `idempotency_record`) and write access only on reconciliation/case tables.
  Remove reconciliation table privileges from `ledger_app`. Stamp `executed_db_role` via `BEFORE
  INSERT`/`UPDATE` triggers to `current_user`, and enforce append-only history via triggers.
- **Why**: Database privileges enforce read-only ledger access independently of application code, and
  trigger-stamped roles prevent forged writer attribution. Rejected alternatives: single role with
  careful code (no enforcement), separate microservice (ADR-1), and `SECURITY DEFINER` functions
  (hides real session role).
- **Trade-off**: Requires two connection pools, cross-domain reads (trace) delegate reconciliation
  queries through the reconciliation service, the single JVM still holds both role passwords, and a
  DBA/table owner can drop triggers.

## ADR-10 Two state lines, maker-checker, and fact changes

- **Problem**: Operators need a controlled workflow to investigate and close discrepancies without
  rewriting technical facts or approving their own proposals—even if a rejudge changes the facts
  mid-review.
- **Decision**: Keep `recon_judgment` (technical facts, `judgment_version`) and `recon_case` (human
  handling, optimistic-lock `version`) separate. Unclaimed cases close automatically (`SYSTEM_CLOSED`)
  when rejudged to `MATCHED` or `NO_LONGER_APPLICABLE`; claimed cases never auto-close and instead
  append `SYSTEM_FACT_CHANGED`. Manual closing requires a maker proposal and a different checker
  approving inside one `CaseService` transaction that locks the judgment row and verifies
  `checker_id <> maker_id` and `judgment_version = proposal_judgment_version`. Database `CHECK`
  constraints independently enforce approval field completeness and
  `checker_id <> resolution_maker_id`, while cross-table judgment-version equality is enforced by
  the transactional lock and check in `CaseService`.
  Stale proposals return `409 PROPOSAL_STALE` instead of being silently refreshed; legacy tracking
  markers are frozen once a case enters manual handling.
- **Why**: Prevents a rejudge from slipping in between version verification and approval, and keeps
  every approval auditable one by one against the exact proposal it approved (even across reopens).
- **Trade-off**: When facts change during `PENDING_APPROVAL`, operators must explicitly reject and
  re-propose on the new judgment version.

## ADR-11 Backlog metrics and decoupling posting from Kafka

- **Problem**: Operational visibility must reflect true undelivered backlog (including parked
  events) without adding extra monitoring infrastructure, and Kafka outages must never halt posting.
- **Decision**: Compute `/api/ops/metrics` directly from PostgreSQL on each call using the injected
  `Clock`, counting **every** non-`SENT` state (`PENDING`, `CLAIMED`, `NEEDS_MANUAL_REPLAY`) in
  unsent totals and oldest-unsent age, and counting unresolved cases on `ACTIVE` batches only. Keep
  Kafka strictly outside the ledger posting transaction (verified by real broker stop/start drill
  `m6-04` and manual-replay drill `m3-04`). Expose full chronological facts via
  `GET /api/ops/trace/{businessId}` while omitting stored idempotency response bodies and raw event
  payloads.
- **Why**: Table-derived snapshots never lose state on restart, avoid running Prometheus/Grafana in
  the local stack, and let drills assert exact ages at exact clock instants.
- **Trade-off**: No time-series history, alerting, or Prometheus exposition format; each metrics
  call runs two live SQL queries.

## ADR-12 Single-file read-only console

- **Problem**: Readers need a quick way to inspect orders, balances, cases, and timelines without
  adding a frontend build chain or exposing write controls behind demo-only headers.
- **Decision**: Serve one static `console.html` (inline HTML/CSS/JS, no bundler or external assets)
  that issues `GET` requests only, with no buttons or forms for write operations.
- **Why**: Zero frontend build dependencies and zero browser-clickable write surface (while
  `/api/ops/**` write endpoints additionally require Bearer auth per ADR-14). Verified by drill
  `m7-01`, which snapshots every table in
  `public` before and after reading the page and all its endpoints to assert zero mutations.
- **Trade-off**: Case actions require calling the HTTP API directly ([openapi.yaml](openapi.yaml)),
  and the console refreshes only on demand.

## ADR-13 Channel callback HMAC-SHA256 verification and transport clock decoupling

- **Problem**: `POST /api/channel-callbacks/topups` triggers wallet crediting on `SUCCEEDED`
  confirmations. Accepting unverified callbacks allows any caller that can reach port 8080 to forge
  or tamper with channel confirmations. At the same time, drills advance `ledger-app`'s injected
  business `Clock` by hours or days while `channel-sim` runs as an independent HTTP process on real
  wall time.
- **Decision**: Require `X-Channel-Timestamp` (strict decimal UTC epoch seconds) and
  `X-Channel-Signature` (`v1=<64-lowercase-hex>`) on `POST /api/channel-callbacks/topups`. Sign and
  verify HMAC-SHA256 over the exact raw UTF-8 HTTP request body bytes before JSON deserialization:
  `v1\n<METHOD>\n<PATH>\n<X-Channel-Timestamp>\n<raw-utf8-body>`. Enforce a fail-closed time window
  (default `±300s`) using an independent UTC transport wall clock (`Clock.systemUTC()`), never the
  injected mutable business `Clock`, and compare digests with `MessageDigest.isEqual`. Reject startup
  if verification/signing is enabled with a blank/short (`<16` UTF-8 bytes) secret or `maxSkew <= 0`.
- **Why**: Verifying exact raw bytes prevents JSON parser-differential bypasses; decoupling the
  transport clock from the mutable business clock keeps all 53 milestone drills unaffected while
  enforcing real replay-window bounds; startup validation fails fast on misconfiguration.
- **Trade-off**: HMAC + time window bounds the replay window rather than eliminating in-window
  duplicates (which remain absorbed by `ChannelConfirmationService` `DUPLICATE_NOOP`, terminal
  immutability, and `ledger_transaction UNIQUE(type, business_id)`). Key management uses an
  environment variable with a demo-only local default (no KMS or key rotation yet).

## ADR-14 Minimal operator Bearer authentication and identity binding for ops write endpoints

- **Problem**: Maker-Checker separation (`ManualResolutionController`, `CaseController`) previously
  trusted a client-supplied `X-Operator-Id` header, allowing any caller to forge another operator's
  identity to self-approve proposals or invoke state-changing `/api/ops/**` write actions without
  credentials.
- **Decision (Plan 2A)**: Protect all non-read-only `/api/ops/**` endpoints (`POST`/`PUT`/`PATCH`/`DELETE`)
  with a lightweight Spring MVC `HandlerInterceptor` (`OpsAuthInterceptor`) backed by a static
  `Map<operatorId, token>` (`ledger.ops-auth.tokens`), using constant-time `MessageDigest.isEqual`
  comparison across all configured tokens. Reject missing/non-Bearer headers with `401 OPS_AUTH_REQUIRED`
  and invalid tokens with `401 OPS_AUTH_INVALID`. Bind the server-derived `authenticatedOperatorId`
  onto the request so `ManualResolutionController` and `CaseController` never trust client-supplied
  `X-Operator-Id`, rejecting any mismatched `X-Operator-Id` with `403 OPERATOR_IDENTITY_MISMATCH`.
  Reject startup fail-closed if `tokens` is empty, has invalid `operatorId` syntax, has tokens under
  16 UTF-8 bytes, or maps the same token to multiple operators. Keep read-only `GET /api/ops/**`
  and `/console.html` public (ADR-12).
- **Why**: Enforces authentic four-eyes identity binding and protects every operator write surface
  without introducing Spring Security, OAuth2/OIDC, Keycloak, or Flyway schema migrations, while
  preserving zero-login local inspection via the read-only console (`m7-01`).
- **Trade-off**: Static Bearer tokens demonstrate identity binding and anti-spoofing only—they do
  not provide production IAM, RBAC, token expiration/rotation, or KMS integration, and `GET /api/ops/**`
  remains unauthenticated on the local loopback binding.
