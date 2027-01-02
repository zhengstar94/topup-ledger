[English](README.md) | [简体中文](README.zh-CN.md)

# topup-ledger

[![CI](https://github.com/zhengstar94/topup-ledger/actions/workflows/drill.yml/badge.svg)](https://github.com/zhengstar94/topup-ledger/actions/workflows/drill.yml)

`topup-ledger` is a locally runnable digital-wallet top-up and payment ledger example built with Spring Boot 3.4, PostgreSQL 16, and Kafka 3.9.

When a user starts a top-up, how does the system keep ledger entries and wallet balances consistent if the payment channel times out, sends duplicate callbacks, or the message broker goes down? And when channel settlement records disagree with the internal ledger, how are discrepancies detected and investigated? This project explores those questions through runnable workflows and automated fault drills.

Everything runs locally against a simulated channel and synthetic data—it is not a production-ready deployment or authentication setup.

## What's included

- **Top-ups, full reversals, and wallet transfers** backed by double-entry ledger entries and idempotency keys.
- **Transactional outbox to Kafka** with bounded automatic retries, manual replay, and idempotent wallet-activity projection.
- **Channel reconciliation** that imports daily settlement files and classifies mismatches before and after cutoff.
- **Maker-checker case handling** running under a separate PostgreSQL role (`ledger_recon_app`) that cannot write ledger tables.
- **Read-only console** (`console.html`) for inspecting balances, reconciliation cases, and per-order timelines.

Prefer to read before running anything? Start with [Architecture](docs/architecture.md) for a 3-minute walkthrough of the top-up, recovery, and reconciliation flows.

## Quick start

Run all commands from the repository root. Requires Docker with Compose v2 and Bash (Java 21 and Maven run inside containers; the manual API walkthrough below also requires `curl`).

**1. Start the local stack** (PostgreSQL, Kafka, ledger service, and simulated channel). The first run pulls images and builds inside containers, which takes a few minutes; ensure local ports `8080` and `8090` are free:

```sh
./scripts/up.sh
```

**2. Open the read-only console** at `http://localhost:8080/console.html` (it starts empty until you create data—expand the walkthrough below to post your first top-up).

<details>
<summary>Try a top-up flow via the API (normal flow)</summary>

Before running the commands below (the simulated channel confirms every top-up as successful after ~1s; fault and discrepancy scenarios are exercised by `./scripts/drill.sh`):

- Run all commands in the **same terminal session** so shell variables (`WALLET_ID`, `MERCHANT_REF`, etc.) carry over.
- Replace each placeholder with the **actual value** returned by the previous step.
- Choose a **fresh unique `IDEMPOTENCY_KEY`** for each new top-up.

**1. Create a wallet** — creates a wallet with an initial balance of `0`; note the returned `walletId`:

```sh
curl -fsS -X POST http://localhost:8080/api/wallets -H 'X-Client-Id: demo'
```

**2. Start a top-up** — simulates a top-up of `1500` cents (15.00 USD under the default currency), creating a `PENDING` order; note the returned `topupId` and `merchantReference`:

```sh
WALLET_ID="replace-with-walletId"
IDEMPOTENCY_KEY="replace-with-unique-key"
curl -fsS -X POST http://localhost:8080/api/topups \
  -H 'X-Client-Id: demo' \
  -H "Idempotency-Key: ${IDEMPOTENCY_KEY}" \
  -H 'Content-Type: application/json' \
  -d "{\"walletId\":${WALLET_ID},\"amount\":1500,\"channel\":\"SIMPAY\"}"
```

**3. Confirm the top-up** — the simulated channel confirms after ~1s; verify `"status":"SUCCEEDED"` (retry after ~1s if still `PENDING`) and note the UTC date (`YYYY-MM-DD`) from `channelCompletedAt`:

```sh
TOPUP_ID="replace-with-topupId"
MERCHANT_REF="replace-with-merchantReference"
curl -fsS "http://localhost:8080/api/topups/${TOPUP_ID}" -H 'X-Client-Id: demo'
```

**4. Check balance and activity** — verify the wallet balance is `1500` and inspect the Kafka-projected `TOPUP_SUCCEEDED` activity entry (projection is asynchronous; retry after a moment if still empty):

```sh
curl -fsS "http://localhost:8080/api/wallets/${WALLET_ID}" -H 'X-Client-Id: demo'
curl -fsS "http://localhost:8080/api/wallets/${WALLET_ID}/activity" -H 'X-Client-Id: demo'
```

**5. Run channel reconciliation** — import the simulated channel's settlement file for that UTC date (`SETTLEMENT_DAY`) to compare against the internal ledger; note the returned `batch.batchId`:

```sh
SETTLEMENT_DAY="YYYY-MM-DD"
curl -fsS -X POST http://localhost:8080/api/ops/reconciliation/batches \
  -H 'X-Client-Id: demo' \
  -H 'Authorization: Bearer local-demo-ops-token-operator-a-0001' \
  -H 'Content-Type: application/json' \
  -d "{\"channel\":\"SIMPAY\",\"settlementDay\":\"${SETTLEMENT_DAY}\"}"
```

**6. Inspect the result and full timeline** — verify the judgment is `MATCHED`, fetch the end-to-end trace for the same `merchantReference`, and open `http://localhost:8080/console.html?ref=<merchantReference>` in a browser to view the timeline:

```sh
BATCH_ID="replace-with-batch.batchId"
curl -fsS "http://localhost:8080/api/ops/reconciliation/batches/${BATCH_ID}/judgments" -H 'X-Client-Id: demo'
curl -fsS "http://localhost:8080/api/ops/trace/${MERCHANT_REF}" -H 'X-Client-Id: demo'
```

</details>

**3. Optional: run automated fault drills** (all 53 drills with global ledger audits, or a single group such as `./scripts/drill.sh m1`). You do not need to run `up.sh` first—each drill uses isolated databases (and isolated Kafka topics when Kafka is involved), so it never modifies manual demo data. Note that the Kafka outage drill stops and restarts the shared Kafka broker container, so run drills separately from manual testing:

```sh
./scripts/drill.sh
```

**4. Clean up** — stop the containers and remove volumes:

```sh
./scripts/down.sh
```

## Further reading

CI runs 117 automated correctness checks against real PostgreSQL and Kafka (`.github/workflows/drill.yml`). Architecture, trade-offs, verification evidence, and separate performance experiments live in `docs/`:

- [Architecture](docs/architecture.md) & [Data model](docs/data-model.md)
- [State diagrams](docs/state-diagrams.md) & [Reconciliation judgment matrix](docs/reconciliation-matrix.md)
- [Design decisions (ADR)](docs/adr.md) & [OpenAPI specification](docs/openapi.yaml)
- [Global audit invariants](docs/invariants.md) & [Measured evidence](docs/evidence.md)
- [Formal verification (TLA+ / TLC)](docs/formal-verification/outbox-tla/README.md) — bounded model of outbox leasing, token fencing, and replay
- [Performance measurements](docs/performance.md)
- [Known limitations](docs/known-limitations.md)
