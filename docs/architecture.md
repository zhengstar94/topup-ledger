# Architecture

`topup-ledger` is a modular monolith (`ledger-app`) paired with a separate simulated payment channel
(`channel-sim`), backed by PostgreSQL and Kafka.

## 1. System overview

| Module | Role |
|---|---|
| `ledger-app` | Single Spring Boot service split by domain package (ledger, idempotency, top-up, reversal, transfer, outbox, activity, reconciliation, trace). |
| `channel-sim` | Separate Spring Boot process simulating an external payment channel with its own in-memory state; never touches the ledger database. |
| `drills` | Automated fault-injection drills and global ledger audits running against real PostgreSQL and Kafka. |

`ledger-app` and `channel-sim` talk only over HTTP, so timeouts and late callbacks in drills reflect
real socket behavior.

```mermaid
flowchart LR
    client[Caller<br/>X-Client-Id] -->|HTTP| app[ledger-app]
    app -->|JDBC, ledger_app| pg[(PostgreSQL)]
    flyway[Flyway<br/>ledger_migrator<br/>on application startup] -->|DDL, grants| pg
    app -->|HTTP place order / inquiry| sim[channel-sim]
    sim -->|HTTP callback| app
    app -->|outbox relay: produce| kafka[(Kafka<br/>topic wallet-events)]
    kafka -->|consume| app
```

## 2. How a top-up completes

1. **Idempotent intake**: `POST /api/topups` claims an idempotency key so retries never create a
   second order (completed duplicates replay the original answer; in-flight concurrent retries
   return `409`; mismatched payloads return `422`).
2. **Persist before network I/O**: A short transaction saves the `PENDING` order and commits before
   calling the channel, so no database transaction is held open across HTTP calls.
3. **Channel confirmation**: Confirmation, whether via callback or background inquiry, flows through
   one confirmation path. On the first matching success, **one** PostgreSQL transaction marks the
   order `SUCCEEDED`, writes double-entry ledger postings, updates the wallet balance, and records
   an outbox event.
4. **Outbox relay and projection**: The outbox relay publishes committed events to Kafka and waits
   for broker acknowledgements outside the business transaction, and the consumer updates the wallet
   activity feed.

Successful full reversals and wallet-to-wallet transfers follow the same atomic boundary (a reversal
with insufficient balance stays pending without posting entries until retried).

## 3. Failures and consistency

- **Channel timeouts and uncertain responses**: A timeout is never treated as failure. The order
  stays `PENDING` and a background inquiry job polls the channel. If the channel explicitly reports
  no record of the order, the service performs a bounded number of resends using the original
  business reference, relying on channel-side idempotency.
- **Broker outages and worker crashes**: Because ledger postings and outbox events commit in the
  same transaction, Kafka downtime never blocks core ledger writes. A dedicated outbox scheduler
  drains due events in bounded rounds outside the business transaction. The relay publishes events to
  Kafka and waits for broker acknowledgements, retries failures with backoff (falling back to manual
  replay once automatic attempts are exhausted), and uses lease fencing so stale workers cannot
  overwrite newer state.
- **Duplicate or out-of-order messages**: Delivery is **at-least-once + idempotent consumer** (not
  end-to-end exactly-once). The consumer records each processed event ID and writes wallet activity
  in the same transaction, so duplicates are absorbed and correctness does not depend on Kafka
  ordering.

For exact states, retry/lease rules, and relay batching optimizations, see
[state-diagrams.md](state-diagrams.md), [adr.md](adr.md), and [performance.md](performance.md).

## 4. Reconciliation and discrepancy handling

Reconciliation and discrepancy handling are isolated from core ledger writes in both application
wiring and PostgreSQL privileges:

```mermaid
flowchart LR
    subgraph app["ledger-app (one process)"]
        T[top-up, reversal, transfer,<br/>outbox relay, consumer]
        R[reconciliation: import,<br/>rejudge, case handling]
    end
    T -- "pool 1: ledger_app" --> L[(ledger tables:<br/>entries, wallets, orders, outbox)]
    R -- "pool 2: ledger_recon_app<br/>SELECT only" --> L
    R -- "pool 2: ledger_recon_app<br/>read and write" --> C[(reconciliation and case tables)]
    T -. "no privilege" .-> C
```

- **Read-only ledger boundary**: Reconciliation runs on its own connection pool under PostgreSQL
  role `ledger_recon_app`, which has `SELECT`-only privilege on ledger tables (`SQLSTATE 42501` on
  writes) and read/write access on reconciliation and case tables.
- **Settlement comparison**: Daily settlement files are fetched from the simulated channel outside
  any transaction, verified, and compared against internal records using a deterministic judgment
  matrix ([reconciliation-matrix.md](reconciliation-matrix.md)).
- **Two-line state and maker-checker**: Technical judgments and manual investigation cases evolve
  independently. Manual approval to close a case requires two different operator IDs (maker and
  checker) with optimistic locking and append-only history, while unclaimed differences that resolve
  on rejudge can be closed automatically by the system. Case actions never alter balances or
  technical judgments.

## 5. Observability and verification

- **End-to-end trace & metrics**: One trace endpoint stitches a business reference across orders,
  ledger entries, outbox events, Kafka consumption, and reconciliation results; a metrics endpoint
  reports live backlog and unresolved-case counts.
- **Read-only console**: `/console.html` is a single static page backed by read-only `GET` queries
  (its dedicated `/api/console/*` list endpoints return `405` on other methods and omit internal
  payloads and lease tokens).
- **Deterministic verification**: Business logic reads UTC time from an injected `Clock`, and named
  fault-injection points exist only in the `drill` profile (no-ops in normal runs). Inbound channel
  callbacks verify HMAC-SHA256 signatures (ADR-13) and `/api/ops/**` write endpoints bind operator
  identity from demo static Bearer tokens (ADR-14); `X-Client-Id` remains demo caller separation
  rather than production authentication.

### Reference documents

- API endpoints and schemas: [openapi.yaml](openapi.yaml)
- Tables, constraints, and migrations: [data-model.md](data-model.md)
- State machines and refusal codes: [state-diagrams.md](state-diagrams.md)
- Design decisions: [adr.md](adr.md)
- Global audit invariants & evidence: [invariants.md](invariants.md), [evidence.md](evidence.md)
- Performance measurements: [performance.md](performance.md)
