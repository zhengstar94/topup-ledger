# Known limitations

`topup-ledger` is a locally runnable learning and engineering project built against a simulated
channel and synthetic data. The boundaries below are intentional scope limits or demo-environment
shortcuts; do not deploy this repository as-is to production.

## 1. Security and deployment boundaries

- **Not production-ready**: fictional channel and synthetic data only; no real payment integration.
- **No production IAM / RBAC / OAuth2**:
  - `X-Client-Id` separates demo callers (idempotency keys and wallets); it is not authentication or
    authorization.
  - All `/api/ops/**` write endpoints (`POST`/`PUT`/`PATCH`/`DELETE`) enforce fail-closed static
    Bearer token authentication (`ledger.ops-auth.tokens`, constant-time comparison) and bind
    server-derived operator identity into Maker-Checker workflows (rejecting mismatched
    `X-Operator-Id` headers with `403 OPERATOR_IDENTITY_MISMATCH`). However, this is a minimal
    static-token demonstration of identity binding and anti-spoofing four-eyes control, not
    production IAM, RBAC, token expiration/rotation, or KMS integration.
  - Read-only `GET /api/ops/**` endpoints (metrics, trace, reconciliation/case/manual-handling
    queries) and the read-only console (`/console.html`) intentionally remain accessible without
    login for local inspection (Compose binds port 8080 to `127.0.0.1`).
- **Channel callback verification boundaries**: `/api/channel-callbacks/topups` now enforces
  fail-closed HMAC-SHA256 verification (`X-Channel-Signature: v1=<64-hex>`) over exact raw UTF-8
  request bytes (`v1\n<METHOD>\n<PATH>\n<X-Channel-Timestamp>\n<raw-utf8-body>`) and an independent
  UTC transport wall-clock window (`X-Channel-Timestamp`, default `±300s`), rejecting startup if
  the secret is missing/under 16 bytes or `maxSkew <= 0`. Remaining limits:
  - In-window duplicate callbacks are absorbed by existing business idempotency
    (`ChannelConfirmationService` `DUPLICATE_NOOP`, terminal immutability, and
    `ledger_transaction UNIQUE(type, business_id)`) rather than a per-request nonce store.
  - The shared HMAC secret is configured via environment variable (`LEDGER_CALLBACK_HMAC_SECRET`)
    with a demo-only local default; there is no KMS integration or multi-key secret rotation.
- **Unrestricted simulator callback URL**: the simulated channel sends callbacks to the
  caller-provided `callbackUrl` without an allowlist. Run it only in a trusted, isolated local
  environment; Compose's loopback binding limits inbound exposure, not outbound requests.
- **Database role boundaries**: the application runtime account (`ledger_app`) cannot modify or
  delete ledger entries, and `ledger_recon_app` cannot write ledger tables. However, a database
  administrator or table owner can still modify anything (for example by dropping triggers), and the
  single application process holds the passwords of both runtime roles. `executed_db_role` records
  the writing PostgreSQL session role, not an authenticated person.

## 2. Business scope

- **Single currency**: one configured currency (`ledger.currency`, default USD); no multi-currency.
- **Unbounded idempotency storage**: idempotency records never expire in v1, so the table grows
  without bound.
- **Unresolved top-ups**: an order whose resend budget is exhausted stays `PENDING` with
  `needs_manual_handling`. Operators can close those orders through the Maker-Checker
  manual-resolution API after system-collected channel evidence (protected by ADR-14 static Bearer
  token identity binding for demo separation of duties, not production IAM). A first
  confirmation with a different amount leaves the order `PENDING` and records `CHANNEL_CONFLICT`,
  with no automated resolution.
- **In-memory simulator**: `channel-sim` keeps its state in memory; restarting it forgets its
  orders.
- **Internal reversals only**: a reversal is an internal ledger correction, not a channel refund or
  chargeback, and nothing is sent to the channel. Only full reversal of a `SUCCEEDED` top-up is
  supported (no partial reversal, no reversal of a reversal).
- **No negative balance, wallet freezing, or suspense account**: a reversal finding insufficient
  balance stays `PENDING_INSUFFICIENT_FUNDS` until an operator retries it (no automatic retry or
  cancellation, and wallets are never frozen while waiting, so a reversal can wait indefinitely).
- **Same-currency internal transfers**: transfers move funds between wallets of this ledger in the
  same currency only (source wallet must belong to the caller; destination wallet may belong to
  another caller).

## 3. Event delivery and outbox

- **At-least-once semantics**: delivery is "at-least-once delivery + idempotent consumer"; no
  end-to-end exactly-once is claimed.
- **Synchronous Kafka publishing**: the relay publishes events synchronously one at a time and waits
  for each acknowledgement (bounded draining, set-based claiming, segmented `SENT` write-back, and
  an active partial index are archived in [docs/performance.md](performance.md); bounded async
  publishing was explored and intentionally not merged after failing its 100k sustained gate).
- **Manual replay and unreadable records**: an event in `NEEDS_MANUAL_REPLAY` stays there until an
  operator explicitly replays it (only events in that state can be replayed). A Kafka record that is
  not a readable event is logged and skipped.
- **Fail-closed consumer retry (no silent skip)**: for listener exceptions that are not an
  explicit skip from the projector (invalid JSON still returns `SKIPPED_INVALID` and is not an
  error-handler path), the consumer uses a fail-closed `DefaultErrorHandler` with
  `FixedBackOff(1s, UNLIMITED_ATTEMPTS)`. It blocks and retries the same record and does not
  advance the committed offset past a failed record. Tradeoffs:
  1. When one consumer thread owns multiple partitions, blocking on a single record can stall the
     other partitions assigned to that same consumer.
  2. The 1s short backoff lowers rebalance risk during transient faults, but it does not by itself
     guarantee that `max.poll.interval.ms` is never exceeded under every failure mode.
  3. A permanent code error also blocks consumption; this project currently has no DLT topic and no
     dead-letter replay system.
- **Eventual read model**: `wallet_activity` is a read model built from events and can lag behind
  the ledger; `ledger_entry` and `wallet.balance` are the source of truth.
- **Single-broker local Kafka**: one Kafka broker, one replica in the local environment.
- **Latest delivery attempt only**: the outbox row keeps only the latest delivery attempt (attempt
  count, last claim time, last error); earlier attempts are not stored row by row.

## 4. Reconciliation and case handling

- **Detection and tracking only**: reconciliation never modifies the ledger, never posts an
  unrecorded channel success, and performs no real settlement or bank-statement booking.
- **Original top-ups only**: settlement files cover original top-up settlements only (no channel
  refunds, chargebacks, or fees). v1 imports files only by pulling from the simulated channel
  (uploading arbitrary external files is not supported).
- **Explicit rejudge scope**: judgments change only on an explicit rejudge (no scheduled rejudge),
  and only `TIMING_PENDING`, `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED`, and `STALE_PENDING` are
  reviewed; other judgment types never change after import. Accordingly, a manually closed case is
  reopened by the system only if its judgment was one of those three.
- **Cross-day settlement movement**: when a late confirmation moves a `PENDING` order to another
  settlement day, rejudging the old batch marks it `NO_LONGER_APPLICABLE` and rejudging the new
  day's batch picks it up. Rejudging one batch does not rejudge the other; until both are rejudged,
  the order appears in neither as an open item.
- **Manual environment ready marker vs. cutoff**: under `./scripts/up.sh` (manual environment), the
  simulated channel does not expose scenario controls, so it returns `ready = false` during UTC
  settlement day D and automatically returns `ready = true` once UTC day D ends (`D+1 00:00 UTC`).
  However, reconciliation cutoff requires both the ready marker and the end of UTC day `D+1`
  (`D+2 00:00 UTC`). If a single-sided difference persists (the other side never arrives to match),
  it stays `TIMING_PENDING` until `D+1` ends and the batch is rejudged; convergence to
  missing-record types after cutoff is therefore verified by the drill suite (injected clock +
  scenario control) rather than by waiting in real time.
- **Case workflow limits**:
  - `TIMING_PENDING` cannot be closed by hand. While a single-sided difference persists, its case
    stays open until either the matching counterparty record arrives and a rejudge resolves it to
    `MATCHED`, or both the ready marker and reconciliation cutoff (`D+1` end of day UTC) have passed
    and a rejudge converges it to a concrete missing-record type.
  - A case is closed with free-text classification, evidence reference, and conclusion; evidence
    references are not verified against external systems and nothing is booked.
  - There is no assignment, queue, deadline, or notification for cases, and a claim cannot be
    released or handed over; any operator can continue a claimed case.

## 5. Observability, console, and testing

- **Snapshot metrics only**: `/api/ops/metrics` is a JSON snapshot computed by two SQL queries on
  each call, with no time series, no alerting, no Prometheus format, and no Kafka consumer lag metric
  (drills check consumption per `event_id` in `wallet_activity` instead).
  `outbox_oldest_unsent_age_seconds` counts from the event's original `created_at`, even after an
  operator replay.
- **Single-broker outage drill scope**: the Kafka outage drill stops and starts the single broker
  container via the Docker socket mounted into the drill container, with outage duration shorter
  than the five automatic attempts. Network partitions, slow brokers, and multi-broker failover are
  not covered.
- **OpenAPI schema checking**: [docs/openapi.yaml](openapi.yaml) was checked against controllers for
  every path and HTTP method; response body fields are not validated against schemas automatically.
- **Read-only console limits**:
  - List endpoints under `/api/console/` return at most 200 rows each (newest first) with no paging.
  - The page does not auto-refresh ("Reload all" re-fetches), is in English only, and was viewed in
    Chrome only.
  - The read-only drill verifies zero table mutations by sending the console's HTTP requests from
    the drill client; it does not drive a real browser, so visual rendering is not asserted by CI.
