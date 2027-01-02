# Performance measurements

Measured wall-clock results from same-host Docker runs against real PostgreSQL 16.6 (and real
Kafka 3.9.0 for the outbox path). These measurements archive controlled before-and-after
comparisons for specific optimizations; they are **observations under the stated test conditions,
not production SLA guarantees**.

### How to read this document

- **Reconciliation batching**: [Section 1](#1-reconciliation-batch-write-performance) covers 20k
  settlement-file imports and rejudging under `ledger_recon_app`.
- **Outbox recovery & relay**: [Sections 2–5](#2-outbox-backlog-recovery-bounded-drain-and-scheduler-isolation)
  trace the step-by-step evolution of outbox draining, set-based claiming (Phase 2A), segmented
  `SENT` write-back (Phase 2B), active partial indexing (Phase 2C), and the **unmerged** async
  Kafka publishing experiment (Phase 3A).

> **Public snapshot scope**: The historical development commit SHAs, external heavy benchmark
> harnesses, and raw result archives referenced below were recorded during private development and
> are **not** distributed with this single-commit public snapshot. Regular CI in this repository
> validates correctness only (**117** checks: 53 milestone drills with 28 global audit checks each,
> plus 64 targeted regressions across reconciliation batching, outbox Phases 1, 2A, 2B, and 2C,
> consumer DB-fault fail-closed recovery, deadlock barrier regressions, manual-resolution,
> channel-callback HMAC-SHA256 verification, and `/api/ops/**` operator Bearer authentication)
> and does **not** assert speedup ratios.

### Test conditions and evidence boundaries

- **Runtime configuration (historical source defaults)**: Unless a specific section notes runtime
  overrides, the archived benchmark commits define a same-host Docker stack with PostgreSQL 16.6
  (image-default memory settings, `max_connections=300`, HikariCP max `16` for `ledger_app` and `8`
  for `ledger_recon_app`) and a single-broker Kafka 3.9.0 instance (`RF=1`, so `acks=all` incurs no
  cross-replica ISR replication latency). In those historical source defaults, `wallet-events` uses
  `3` partitions, `@KafkaListener` leaves Spring Kafka `concurrency` unset (default `1`) with
  `ack-mode: record`, and `outbox-delay` is `1s` (single batch per tick before Phase 1; bounded by
  `outbox-max-batches-per-round: 100` and `outbox-max-round-duration: 2s` from Phase 1 onward, with
  `batch-size: 50`).
- **Sampling and pairing**: Each scenario ran 3 times per side. Sections 1–4 used sequential
  non-alternating runs, so cross-window host variance can enter the observed delta (for example,
  Section 4's 10k `+46.5%` gain coincided with lower Kafka ACK latency and cannot be attributed
  solely to segmented write-back). Only the clean-environment Phase 2C 100k and long `SENT` prefix
  retests and the Phase 3A experiment used 3 alternating pairs (`B → Opt`, `Opt → B`, `B → Opt`).
- **Observability scope**: Host hardware specifications and container-level CPU, I/O, or PostgreSQL
  wait-event profiling are not included in the archived measurement notes, so unexplained swings
  (such as the Phase 3A 100k regression) are recorded as observed outcomes rather than attributed root
  causes.

---

## 1. Reconciliation batch-write performance

Measured wall-clock results for importing and rejudging settlement files with **20,000 business references**
on the same machine as PostgreSQL. This section archives a same-basis comparison between the baseline
commit and the optimized batch-write path. It is **not** part of the regular CI drill suite.

### Commits compared

| Role | Full commit SHA |
|---|---|
| Baseline (same repository, before the batch-write changes) | `9b060d044a69aeabcce96074d3674d4c71e2dadc` |
| Optimized batch-write path | `8f87bdcba846e11dfcb51a81da8d2b7de4c3de38` |

### Environment and measurement scope

- Same-host Docker: application under test and PostgreSQL on one machine (not a cross-datacenter claim).
- Real **PostgreSQL 16.6**; reconciliation runs through the **`ledger_recon_app`** datasource.
- Production safeguards retained: `BEFORE INSERT` role-stamp triggers and the **28** global ledger audit checks.
- Warmup: **500** business references, then **3** independent timed runs per scenario. Throughput uses
  20,000 business references as the denominator.
- These 20k runs are kept **outside** regular CI. The in-repo lightweight regressions cover correctness
  only (`scripts/reconcile-batch-regression.sh`).

#### Two metrics (do not mix them)

1. **`pg_stat_statements` execution counts**: database-side statement executions after
   `pg_stat_statements_reset()`, with `shared_preload_libraries=pg_stat_statements` and
   **`pg_stat_statements.track=all`** (nested statements inside triggers and RI checks are included).
   This is **not** a JDBC round-trip count.
2. **JDBC call / batch counts**: counted on the `ledger_recon_app` `DataSource` by a JDK proxy in the
   external bench: `execute` / `executeQuery` / `executeUpdate` plus `executeBatch` invocations.
   `addBatch` item counts are listed separately and are not added into the JDBC call total.
   **JDBC call counts drop sharply** on the optimized path. These method-call counts must **not** be
   equated with network round trips.

### Results (20,000 business references)

Median is the middle of the three raw times. Speedup is baseline median ÷ optimized median.

#### Pure normal import

| | Baseline `9b060d0…` | Optimized `8f87bdc…` |
|---|---|---|
| File lines / orders / judgments | 20000 / 20000 / 20000 | 20000 / 20000 / 20000 |
| Warmup refs | 500 | 500 |
| 3 raw times (ms) | 3538, 3406, 3333 | 1336, 1048, 1024 |
| Median (ms) | 3406 | 1048 |
| Speedup | — | **3.25×** |
| Throughput (refs/s) | 5872 | 19084 |
| `pg_stat_statements` calls (median run) | 80012 | 40014 |
| JDBC calls (median run) | 40010 | 12 |
| JDBC `executeBatch` / `addBatch` items | 0 / 0 | 0 / 0 |

#### Mixed first import

| | Baseline `9b060d0…` | Optimized `8f87bdc…` |
|---|---|---|
| File lines / orders / judgments | 19334 / 19334 / 20000 | 19334 / 19334 / 20000 |
| Warmup refs | 500 | 500 |
| 3 raw times (ms) | 3790, 3787, 3835 | 1140, 1135, 1108 |
| Median (ms) | 3790 | 1135 |
| Speedup | — | **3.34×** |
| Throughput (refs/s) | 5277 | 17621 |
| `pg_stat_statements` calls (median run) | 88669 | 45361 |
| JDBC calls (median run) | 43340 | 14 |
| JDBC `executeBatch` / `addBatch` items | 0 / 0 | 1 / 1998 |

#### Mixed supersede (revision file)

| | Baseline `9b060d0…` | Optimized `8f87bdc…` |
|---|---|---|
| File lines / orders / judgments | 19334 / 19334 / 20000 | 19334 / 19334 / 20000 |
| Warmup refs | 500 | 500 |
| 3 raw times (ms) | 3862, 3649, 3495 | 1033, 1032, 1079 |
| Median (ms) | 3649 | 1033 |
| Speedup | — | **3.53×** |
| Throughput (refs/s) | 5481 | 19361 |
| `pg_stat_statements` calls (median run) | 89172 | 45664 |
| JDBC calls (median run) | 43541 | 15 |
| JDBC `executeBatch` / `addBatch` items | 0 / 0 | 1 / 2098 |

#### Mixed rejudge

| | Baseline `9b060d0…` | Optimized `8f87bdc…` |
|---|---|---|
| File lines / orders / judgments | 19334 / 19334 / 20000 | 19334 / 19334 / 20000 |
| Warmup refs | 500 | 500 |
| 3 raw times (ms) | 882, 889, 869 | 448, 389, 372 |
| Median (ms) | 882 | 389 |
| Speedup | — | **2.27×** |
| Throughput (refs/s) | 22676 | 51414 |
| `pg_stat_statements` calls (median run) | 11989 | 6024 |
| JDBC calls (median run) | 7992 | 17 |
| JDBC `executeBatch` / `addBatch` items | 0 / 0 | 4 / 4652 |

### Measurement methodology (outside regular CI)

1. Start the real stack with PostgreSQL 16.6 (and enable `pg_stat_statements` with `track=all` if you
   want the database-side counts above).
2. Build the tree at baseline `9b060d044a69aeabcce96074d3674d4c71e2dadc` and at
   `8f87bdcba846e11dfcb51a81da8d2b7de4c3de38` separately.
3. Drive the four scenarios (pure normal import, mixed first import, mixed supersede, mixed rejudge)
   with warmup 500 and three timed runs of 20,000 business references against the `ledger_recon_app`
   datasource; reset `pg_stat_statements` before each timed section and record JDBC proxy counts
   separately.
4. Compare medians and the two metrics independently. Never treat JDBC method-call counts as
   network round trips.

The heavy 20k harness and raw result files are kept outside this repository as archived evidence,
not included in this repository; they are not wired into `scripts/drill.sh` or GitHub Actions.

Correctness for the batch path (`merchant_reference` association, rejudge `added > 0`, and mid-batch
atomic rollback) is covered by `scripts/reconcile-batch-regression.sh` on real PostgreSQL.

---

## 2. Outbox backlog recovery (bounded drain and scheduler isolation)

Measured end-to-end backlog recovery (from pre-seeded `PENDING` outbox rows through Kafka delivery
to idempotent consumer persistence in `wallet_activity` and `consumed_event`) on real PostgreSQL 16.6
and real Kafka 3.9.0.

### Why this change helps, and its limits

- **Root bottleneck addressed**: In the baseline, `OutboxScheduler` ran one batch (`batch-size=50`)
  per trigger with `fixedDelay=1s`, capping default scheduled delivery at roughly **50 events/s**
  regardless of database or Kafka headroom. In addition, `OutboxScheduler` and `TopupScheduler`
  shared Spring's default single-threaded scheduler.
- **Change scope**: `OutboxScheduler` now drains consecutive full batches within a bounded round
  (`outbox-max-batches-per-round=100`, `outbox-max-round-duration=2s` checked only between batches
  so an in-flight batch is never interrupted, guarded by a non-reentrant lock). `LedgerSchedulingConfig`
  assigns dedicated single-thread schedulers (`outboxTaskScheduler` and `topupTaskScheduler`) while
  preserving `ledger.scheduling.enabled=false`.
- **What did NOT change**: No extra CPU/memory, brokers, Kafka partitions (still 3), or HikariCP
  pool capacity (still 16 on the application pool). `OutboxRelay` still runs the same claim SQL,
  synchronous `kafka.send(...).get(...)` with `acks=all`, conditional `(id, claim_token)` write-back,
  lease/retry/dead-letter rules, and `FaultPoints`. The Kafka consumer (`WalletEventListener` /
  `WalletActivityProjector`) was not changed.
- **Costs and limits**: The 1-second fixed delay still applies between bounded drain rounds and
  when idle; removing it between consecutive batches inside a round exposes the per-row database
  claim and write-back overhead (~151 SQL calls per healthy full 50-row batch: 101 claim
  statements plus 50 write-back updates, derived from the healthy full-batch code path, not an
  independently measured SQL execution count) and synchronous Kafka ACK latency. Sustained
  throughput is bounded by those per-row operations and the shared host resources, and long-running
  drain rounds yield between batches when either cap is reached.

### Commits compared

| Role | Full commit SHA |
|---|---|
| Baseline (default 1s fixed-delay single-batch scheduler) | `f712f3b4fc0c420e03a5b44c866541da314de4be` |
| Optimized (bounded continuous drain + isolated scheduler channels) | `0b638c630df70b64675e6b080e21f8137dd5d593` |

*(Baseline measurements were run against the exact read-only source tree of `f712f3b4…`, tree SHA
`ad38608f22427033d4ab30771a2b5a761f24c12f`.)*

### Backlog recovery results (real PostgreSQL 16.6 + real Kafka 3.9.0, 3 independent runs each)

Large backlogs were seeded directly into an isolated test database with valid synthetic ledger and
outbox data for benchmark setup only; these runs measure backlog recovery throughput, not live
order-creation throughput. Throughput is measured as **final consumer-applied `wallet_activity`
events/s**, not `kafka.send()` call rate. Full-drain runs (`1k`, `10k`) verified every target event
reached `SENT` with a 1:1 match in `wallet_activity` by `event_id` (zero missing, zero duplicate).

#### Full drain: 1,000 and 10,000 events

| Scenario | Metric | Baseline 3 runs (median) | Phase 1 3 runs (median) | Speedup (median) |
|---|---|---|---|---|
| 1,000 events | Full drain time (ms) | 21025, 20793, 20724 (**20793**) | 2508, 1926, 1837 (**1926**) | **10.8×** |
| 1,000 events | Applied throughput (events/s) | 47.56, 48.09, 48.25 (**48.09**) | 398.72, 519.21, 544.37 (**519.21**) | **10.8×** |
| 1,000 events | T0 → consumed P95 (ms) | 20032, 19802, 19738 (**19802**) | 2364, 1844, 1769 (**1844**) | — |
| 10,000 events | Full drain time (ms) | 206551, 206472, 206166 (**206472**) | 10890, 9054, 8508 (**9054**) | **22.8×** |
| 10,000 events | Applied throughput (events/s) | 48.41, 48.43, 48.50 (**48.43**) | 918.27, 1104.48, 1175.36 (**1104.48**) | **22.8×** |
| 10,000 events | T0 → consumed P95 (ms) | 196256, 196164, 195860 (**196164**) | 10551, 8716, 8214 (**8716**) | — |

#### Large backlog window: 100,000 events (nominal 60s window, throughput by actual elapsed time)

| | Baseline `f712f3b4…` | Phase 1 `0b638c63…` |
|---|---|---|
| Actual elapsed window (s), 3 runs | 61.7, 61.8, 61.4 | 61.50, 61.50, 61.44 |
| Applied `wallet_activity` count, 3 runs (median) | 2850, 2900, 2813 (**2850**) | 61750, 38263, 60900 (**60900**) |
| Applied throughput by actual elapsed time (events/s) | ~46.2, ~46.9, ~45.8 (**~46.2**) | **1004.00, 622.19, 991.19** (**991.19**) |
| Remaining unfinished at window end | 97150, 97100, 97163 | 38250, 61716, 39100 |

- **100k run-to-run variance and count-reconciliation notes**:
  - Run 2 dropped to `622.19 events/s` (38,263 applied) versus `1004.00` and `991.19 events/s` on
    runs 1 and 3, and showed a 21-event gap between net backlog drop (-38,284) and applied count
    (38,263). Because that original run only stored aggregate counts without per-event IDs, the
    **historical cause of that 21-event gap is unverified** and is reported as such rather than
    retroactively explained.
  - A separate, independent 100,000-row point-in-time join check by `event_id` (60.38s elapsed,
    49,717 applied, `823.46 events/s`) confirmed **0 anomalies**: all `49,750` `SENT` events had
    both `consumed_event` and `wallet_activity` rows, and all `50,250` `PENDING` events had neither.
    The 27-event difference between the separately sampled aggregate counts (`-49,744` vs `49,717`)
    is consistent with the separately sampled counters; the exact identities and cause were not
    established. The point-in-time join found no mismatches.

### Main-transaction and connection-pool protection (limited-sample observations)

Both no-backlog and active-recovery groups ran with **default scheduling enabled** and identical
alternating two-wallet transfer workloads (3 independent runs each). Active-recovery runs kept a
non-empty outbox backlog throughout the entire window (5 TPS: ~49,800 down to 36,070–42,103; 20 TPS:
80,000 down to 63,200–71,500). Sample sizes (60 and 300 transfers per run) are **limited-sample
observations**, not statistical guarantees.

HikariCP acquisition timing uses nanosecond precision (`recordConnectionAcquiredNanos`) converted to
fractional milliseconds and reflects **all real borrowers on the application pool (max 16)**,
including transfers, outbox relay, and consumer, not transfers alone.

| Workload | Metric | No-backlog median (ms) | Active-recovery median (ms) | Delta (ms) | Failures / Acquire timeouts |
|---|---|---|---|---|---|
| 5 TPS / 60 transfers | Transfer P95 | 11.249 | 10.876 | -0.374 | 0% / 0 |
| 5 TPS / 60 transfers | Transfer P99 | 28.743 | 17.480 | -11.263 | 0% / 0 |
| 5 TPS / 60 transfers | Pool acquire P95 | 0.0307 | 0.0008 | -0.0299 | 0 |
| 5 TPS / 60 transfers | Pool acquire P99 | 0.4916 | 0.0011 | -0.4905 | 0 |
| 20 TPS / 300 transfers | Transfer P95 | 6.450 | 6.934 | +0.484 | 0% / 0 |
| 20 TPS / 300 transfers | Transfer P99 | 14.234 | 17.539 | +3.305 | 0% / 0 |
| 20 TPS / 300 transfers | Pool acquire P95 | 0.00149 | 0.00079 | -0.0007 | 0 |
| 20 TPS / 300 transfers | Pool acquire P99 | 0.0191 | 0.0012 | -0.0179 | 0 |

- **Disclosed evidence boundary**: The harness summary logged `hikariMetricsTrackerInjected=false`
  (`MetricsTrackerFactory can only be set one time`), yet every run recorded real acquisition
  samples (358–1,769 samples under no-backlog; 16,000–35,700 samples during active recovery).

### Inquiry scheduler fairness under active drain

Both groups ran with default scheduling enabled (3 independent runs each, 10 due `PENDING` top-up
orders matching the real `TopupInquiryJob` predicate, `pendingTopupsAtDueCheck=10` on all 6 runs).
Latency is measured from **scheduler release time after confirming the orders were due** to the
**`GET /channel/orders/...` request arrival** recorded via external Tomcat access logging on
`channel-sim` (without modifying production code). All 10/10 orders reached a terminal state in
every run; reaching a terminal state does **not** equate to all orders posting as succeeded.

| Metric (scheduler release → first channel `GET` arrival) | No-backlog 3 runs (median) | Active-drain 3 runs (median) | Delta (median) |
|---|---|---|---|
| P95 (ms) | 681.915, 607.973, 657.020 (**657.020**) | 708.745, 387.467, 547.566 (**547.566**) | -109.454 |
| P99 (ms) | 682.995, 609.053, 658.100 (**658.100**) | 709.825, 389.627, 549.006 (**549.006**) | -109.094 |
| Max (ms) | 683.265, 609.323, 658.370 (**658.370**) | 710.095, 390.167, 549.366 (**549.366**) | -109.004 |

- **Concurrent drain overlap**: During the three active-drain inquiry windows, outbox drain actively
  advanced by **761, 829, and 598 events** (remaining backlog moving from 20,000 to 19,258 / 19,192 /
  19,416), confirming true overlap rather than an idle non-zero queue.
- **Proxy metric and disclosed boundary**: Polling `last_inquiry_at` at 200 ms intervals yielded
  consistent deltas (P95 `-39.05 ms`, P99 `-35.81 ms`, max `-35.00 ms`). The harness's auto-generated
  summary JSON still labeled the run as proxy-only while the companion access-log assessment
  computed the exact `GET` arrival figures above.

### Regular CI vs. external benchmarks (Phase 1)

- **Regular CI (`scripts/outbox-phase1-regression.sh`)**: Runs 9 lightweight correctness tests
  covering bounded drain (batch cap and inter-batch duration cap), empty-queue non-spinning,
  exception recovery and reentry lock release, and lightweight Spring context verification of
  isolated scheduler beans (`enabled=true` and `enabled=false`). CI enforces exact Surefire XML
  counts (`9/9`, `0 skipped`) via JDK `DocumentBuilderFactory`.
- **External benchmark methodology**: The archived runs built `f712f3b4…` and `0b638c63…` separately against real PostgreSQL
  16.6 and real Kafka 3.9.0 with default container/pool/partition settings, seed valid synthetic
  ledger/outbox data into an isolated test database, and measure 3 independent runs per scenario
  with monotonic timers. External benchmark harnesses, internal host paths, and local demo
  credentials are kept out of this document.

---

## 3. Outbox set-based claim (Phase 2A)

Measured impact of replacing the per-row park and claim `UPDATE` loops inside `OutboxRelay.claim()`
with set-based SQL (`WHERE id = ANY (?)` for exhausted rows, then `UNNEST(?::bigint[], ?::uuid[])`
mapped explicitly by `id`), while keeping default `outbox-delay=1s`, synchronous
`kafka.send(...).get(...)` (`acks=all`), single-row `SENT`/failure write-back, consumer, and all
resource limits unchanged.

### Commits compared and traceability

| Role | Full commit SHA |
|---|---|
| Baseline (Phase 1 merged on `main`, per-row `claim()` loop) | `3d6282551fbd19200901437e470ad183463ff2a7` |
| Phase 2A (set-based `OutboxRelay.claim()` only) | `8d107cc9266c5433c639ade9ef642d18d903a3f9` |

- Baseline runs used the exact read-only source tree of `3d628255…` (tree SHA
  `a127ba4101b575d6979e69f2886955f2a37efd89`).
- **Traceability note**: The Phase 2A performance benchmarks below were measured on the 6-test
  pre-hardening build; only `OutboxPhase2aTests.java`, the Phase 2A regression script, and
  `.github/workflows/drill.yml` were subsequently hardened to 8 tests in commit `8d107cc9…` (tree
  SHA `f0ef211ddeabf6b18eef61e151db16fc8c5fd4b8`). The production `OutboxRelay.java` blob
  (`3548540260eb25a6523354f028c9b2d9e32230bf`) is byte-identical between the benchmarked build and
  `8d107cc9…`.
- **Environment**: Same-host Docker against real PostgreSQL 16.6 and real Kafka 3.9.0 (3 partitions,
  application pool max 16), using valid synthetic seeded backlogs across 3 independent runs per
  scenario in external heavy benchmarks kept outside regular CI.

### Layered results (do not equate local `claim()` speedup with end-to-end speedup)

#### 1) Local `claim()` transaction (healthy 50-row full batches, 60/60 samples)

| Metric | Baseline `3d628255…` | Phase 2A `8d107cc9…` | Change |
|---|---|---|---|
| `JdbcTemplate` application calls per full 50-row batch | 101 | **3** | 101 → 3 *(application calls, not DB network round trips)* |
| `claim()` transaction P50 (median of 3 runs) | 7.276 ms | **1.554 ms** | **4.68×** |
| `claim()` transaction P95 (median of 3 runs) | 9.478 ms | **2.213 ms** | **4.28×** |
| `claim()` transaction P99 (median of 3 runs) | 21.016 ms | **2.745 ms** | **7.66×** |

#### 2) End-to-end backlog recovery (default `outbox-delay=1s`, 3 independent runs each)

All 6 full-drain 10k runs verified 10,000 `SENT` events with 1:1 `wallet_activity` matches (zero
missing, zero duplicate). With synchronous Kafka ACK, per-row `SENT` write-back, and the 1s
inter-round delay unchanged, the observed end-to-end median improvements are modest, and **baseline
vs. Phase 2A run ranges overlap**.

| Scenario | Baseline 3 runs (median) | Phase 2A 3 runs (median) | Median delta |
|---|---|---|---|
| 10,000 events full drain time (ms) | 8867, 7908, 8497 (**8497**) | 8630, 7476, 8082 (**8082**) | -4.9% |
| 10,000 events applied throughput (events/s) | 1128, 1265, 1177 (**1177**) | 1159, 1338, 1237 (**1237**) | **+5.1%** *(ranges overlap)* |
| 100,000 events (~60s window, actual elapsed time, events/s) | 864.5, 747.9, 587.8 (**747.9**) | 945.0, 1272.0, 855.8 (**945.0**) | **+26.4%** *(ranges overlap)* |

### Protection guardrails (default `outbox-delay=1s`, 3 runs each)

- **Main transactions and HikariCP (20 TPS / 300 alternating transfers, limited-sample observations,
  both groups with default scheduling enabled)**: Compared active-recovery against no pre-seeded
  backlog. Guardrail thresholds: 0% transfer failures, transfer P95 delta ≤ +10 ms, transfer P99
  delta ≤ +25 ms, 0 acquire timeouts, pool acquire P95 delta ≤ +5 ms, pool acquire P99 delta
  ≤ +15 ms. HikariCP `recordConnectionAcquiredNanos` reflects **all real borrowers on the
  application pool (max 16)**, not transfers alone. Measured results: 0% failures, 0 acquire
  timeouts, >50k backlog remained at window end; Phase 2A transfer P95 delta
  `-1.307 / +1.069 / -0.217 ms`, transfer P99 delta `+11.459 / +9.008 / +0.385 ms`; pool acquire
  P95 and P99 deltas were negative in all runs.
- **Inquiry scheduler fairness (10 due `PENDING` orders matching the real predicate, 10/10 terminal
  in all 12 scenarios)**: Latency is measured from **scheduler release after confirming the orders
  were due** to `channel-sim` Tomcat access log `GET /channel/orders/...` arrival times (matched
  offline by order reference: 12/12 scenarios 10/10 matched; proxy values not used for pass/fail).
  Reaching a terminal state does **not** equate to all orders posting as succeeded. Guardrail
  thresholds: 100% terminal, P95 delta ≤ +1,500 ms, max delta ≤ +3,000 ms. Phase 2A active-drain
  vs. no pre-seeded backlog deltas: P95 `-429.229 / -156.869 / -112.647 ms`, max
  `-431.029 / -156.419 / -113.547 ms`; Phase 2A vs. baseline active-drain P95 delta
  `-288.158 / -30.268 / +125.585 ms`. Outbox drain actively advanced by **240 / 306 / 377 events**
  during the three Phase 2A inquiry windows.

### Regular CI (Phase 2A)

- **Regular CI (`scripts/outbox-phase2a-regression.sh`)**: Runs 8 isolated PostgreSQL tests
  covering empty/exhausted/mixed batches (per-ID `claimToken` match, low-ID future `PENDING` and
  unexpired `CLAIMED` exclusion, no refill after park), concurrent workers, deterministic
  `FOR UPDATE` `SKIP LOCKED` overlap, trigger-verified park-then-abort full-row rollback, and
  real-path stale success and failure `CLAIM_LOST` write-back rejection. Enforced via strict JDK
  Surefire XML parsing (`8/8`, `0 skipped`).

---

## 4. Outbox segmented `SENT` write-back (Phase 2B)

Measured impact of batching healthy `SENT` write-backs inside `OutboxRelay.deliverBatch()` into
bounded segments (default segment size **10**, externalized via
`ledger.outbox.sent-writeback-batch-size`, defaulting to `min(10, batchSize)` when omitted, and
falling back to per-event immediate write-back when set to `1`). Each segment updates
`outbox_event` in its own short transaction via a single conditional `UNNEST` `UPDATE` guarded by
`id`, `claim_token`, and `status = 'CLAIMED'`, verified against `RETURNING id` before commit.

- **Preserved semantics**: `OutboxRelay.claim()`, synchronous `kafka.send(...).get(...)`
  (`acks=all`), per-event `sent_at` sampling after ACK, immediate write-back on failure paths and
  on final automatic attempts (`attempt >= maxAttempts`), `deliver(Claimed)` single-event behavior,
  `FaultPoints`, `outbox-delay=1s`, consumer implementation, and all container/pool/partition
  limits remain unchanged.

### Commits compared and traceability

| Role | Full commit SHA |
|---|---|
| Baseline (Phase 2A merged on `main`, per-event `SENT` write-back) | `dacd1a61a20c5e868397fe56c6126e9817dd70ce` |
| Phase 2B (bounded segmented `SENT` write-back, segment size 10) | `6a7fef9829c423d10128a9c2eaec1b71060db54f` |

- Baseline runs used the exact read-only source tree of `dacd1a61…` (tree SHA
  `e0e5ba5aa1b541bc0cee92c07e44dc3bd22146ec`).
- **Traceability note (two separate layers)**:
  1. *Benchmark build vs. post-benchmark configuration compatibility*: During the Phase 2B
     performance benchmarks below, the effective segment size was **10** and production
     `OutboxRelay.java` (blob `4ffa37474284dbc513c75c69c97d5c667971bb7d`) was unchanged through the
     final commit. After the benchmarks completed, `LedgerProperties.java` and `application.yml`
     were adjusted for omitted-property compatibility (`min(10, batchSize)` when omitted, which
     still resolves to `10` under the default `batch-size=50`).
  2. *Final test-hardening round*: In the subsequent test-hardening round leading to commit
     `6a7fef98…` (tree SHA `c72dbf359ccbf06b687bcdcffb8fd52e287f4138`, merged to `main` at
     `d85051021da2c1d6b5ab19c8a6bbf36d873fc4b3`), only `OutboxPhase2bTests.java` changed; all 7
     other changed files kept identical blob SHAs from the post-compatibility build.
- **Environment**: Same-host Docker against real PostgreSQL 16.6 and real Kafka 3.9.0 (3 partitions,
  application pool max 16), using valid synthetic seeded backlogs across 3 independent runs per
  scenario in external heavy benchmarks kept outside regular CI.

### Layered results (do not conflate local write-back speedup with sustained 100k throughput)

#### 1) Local `deliverBatch()` full 50-row batches (scheduling disabled, 3 runs × 20 batches = 60/60 samples)

| Metric (cross-run median unless noted) | Baseline `dacd1a61…` | Phase 2B `6a7fef98…` (segment 10) | Change |
|---|---|---|---|
| Healthy `SENT` write-back `JdbcTemplate` calls per full 50-row batch | 50 (3/3 runs) | **5** (3/3 runs) | 50 → 5 *(application calls, not DB network round trips)* |
| `SENT` write-back latency P50 | 10.861 ms | **2.562 ms** | **4.24×** |
| `claim()` latency P50 | 2.211 ms | 1.982 ms | — |
| Synchronous Kafka ACK latency P50 | 18.571 ms | 10.198 ms | *(not attributable to segmented write-back)* |
| Full-batch serial total P50 (per-run medians) | 35.468 ms (`35.972, 26.980, 35.468`) | 17.439 ms (`27.734, 17.439, 15.966`) | — |

#### 2) End-to-end backlog recovery (default `outbox-delay=1s`, 3 independent runs each)

All 6 full-drain 10k runs verified 10,000 `SENT` events with 1:1 `wallet_activity` matches (zero
missing, zero duplicate).

| Scenario | Baseline `dacd1a61…` 3 runs (median) | Phase 2B `6a7fef98…` 3 runs (median) | Median change |
|---|---|---|---|
| 10,000 events full drain time (ms) | 7965, 7369, 7965 (**7965**) | 5858, 5437, 5175 (**5437**) | **-31.7%** (**1.46×**) |
| 10,000 events applied throughput (events/s) | 1255, 1357, 1255 (**1255**) | 1707, 1839, 1932 (**1839**) | **+46.5%** (**1.46×**) |
| 100,000 events (~60s window, actual elapsed 61.4–61.7s, events/s) | 976.23, 1211.61, 1277.88 (**1211.61**) | 1169.13, 1561.50, 1055.55 (**1169.13**) | **-3.5%** *(ranges overlap)* |

- **10k cumulative context**: Relative to the original pre-Phase-1 10k full-drain baseline
  (`206,472 ms` / `48.43 events/s` on `f712f3b4…`), the Phase 2B 10k full-drain median
  (`5,437 ms` / `~1,839 events/s`) represents a cumulative **~38×** measured improvement. This
  cumulative ratio applies only to the 10k full-drain scenario and does **not** imply that 100k
  sustained throughput improved by 38×.
- **100k window variance and lag signal**: Phase 2B did **not** show a median improvement on the
  100k sustained window (`-3.5%`, overlapping ranges). At window end, Kafka consumer lag was `0` on
  all three baseline runs, and `0`, `18`, and `4,436` across the three Phase 2B runs (in run 3,
  `wallet_activity` increased by `64,856` while outbox backlog dropped by `69,350`). That
  window-end lag of `4,436` is a signal that warrants coordinated profiling of producer progress,
  consumer progress, lag evolution, and host resource levels; it is **not** proof that the consumer
  is already saturated.

### Protection guardrails (default `outbox-delay=1s`, 3 runs each)

- **Main transactions and HikariCP (20 TPS / 300 alternating transfers, limited-sample observations,
  both groups with default scheduling enabled)**: Guardrail thresholds remained 0% transfer
  failures, transfer P95 delta ≤ +10 ms, transfer P99 delta ≤ +25 ms, 0 acquire timeouts, pool
  acquire P95 delta ≤ +5 ms, pool acquire P99 delta ≤ +15 ms. HikariCP
  `recordConnectionAcquiredNanos` reflects **all real borrowers on the application pool (max 16)**,
  not transfers alone. Measured results: 0% failures and 0 acquire timeouts across all runs.
  Relative to baseline medians:
  - No pre-seeded backlog: transfer P95 `-1.607 ms`, transfer P99 `-1.104 ms`, pool acquire P95
    `-0.0004 ms`, pool acquire P99 `+0.161 ms`.
  - Active recovery: transfer P95 `-0.687 ms`, transfer P99 `-1.324 ms`, pool acquire P95
    `+0.00004 ms`, pool acquire P99 `+0.00006 ms`.
- **Inquiry scheduler fairness (10 due `PENDING` orders matching the real predicate, 10/10 terminal
  in all runs)**: Latency is measured from **scheduler release after confirming the orders were
  due** to `channel-sim` Tomcat access log `GET /channel/orders/...` arrival times (offline full
  match by order reference: 10/10 matched in every run). Reaching a terminal state does **not**
  equate to all orders posting as succeeded. Guardrail thresholds: 100% terminal, P95 delta
  ≤ +1,500 ms, max delta ≤ +3,000 ms.
  - No pre-seeded backlog: P95 `754.868 → 726.300 ms` (`-28.568 ms`), max `757.118 → 728.100 ms`
    (`-29.018 ms`).
  - Active drain: P95 `554.594 → 691.973 ms` (`+137.379 ms`), max `558.194 → 697.373 ms`
    (`+139.179 ms`); minimum observed remaining outbox backlog during first-inquiry observations
    was `99,910 / 99,710 / 99,860` on baseline and `99,910 / 99,860 / 99,820` on Phase 2B (a net
    reduction of `90 / 290 / 140` and `90 / 140 / 180` events from the 100,000 pre-seeded backlog,
    confirming active concurrent drain during inquiry execution).

### Regular CI (Phase 2B)

- **Regular CI (`scripts/outbox-phase2b-regression.sh`)**: Runs 8 isolated PostgreSQL/Kafka
  correctness tests covering healthy segmented write-back with tail flush, independent per-event
  `sent_at` timestamps, real `batchSize=1` lease stealing with per-ID outcome order and
  `CLAIM_LOST` fencing, `sent-writeback-batch-size=1` immediate fallback, invalid config rejection,
  mixed send-failure flush ordering, final automatic attempt immediate write-back, thread interrupt
  status preservation with strict `RETRY_SCHEDULED` / `PENDING` assertions, later-segment DB
  rollback keeping earlier committed segments and halting further sends, and mid-batch simulated
  crash redelivery idempotency across 3 real `TOPUP_SUCCEEDED` events (`delivery_count >= 2` and
  unique `wallet_activity` per `event_id`). Enforced via strict JDK Surefire XML parsing (`8/8`,
  `0 skipped`).

---

## 5. Outbox active partial index (Phase 2C)

Measured impact of adding a partial B-tree index on `outbox_event (id)` restricted to active rows
(`WHERE status IN ('PENDING', 'CLAIMED')`) via Flyway migration
`V6__outbox_active_partial_index.sql`, so PostgreSQL can locate the lowest-`id` claimable rows
without linearly scanning historical `SENT` rows or falling back to a full-backlog sort.

- **Minimal change & preserved semantics**: Zero Java production code changes. `OutboxRelay.claim()`
  retains its exact original SQL predicate, global `ORDER BY id`, `LIMIT`, `FOR UPDATE SKIP LOCKED`,
  single `now`, per-event UUID `claim_token`, retry/park rules, and `deliver(Claimed)` behavior.
  No planner forcing (`enable_*` switches) and no global PostgreSQL parameter tuning were used.
- **Why `outbox_event_due_idx` is kept**: `outbox_event_active_id_idx` indexes only `PENDING` and
  `CLAIMED` rows; it does **not** cover `NEEDS_MANUAL_REPLAY` (which `OutboxOpsController.list` can
  filter on), and repository-only SQL scanning cannot prove that external or operational queries
  never rely on `outbox_event_due_idx`.

### Commits compared and traceability

| Role | Full commit SHA |
|---|---|
| Baseline (Phase 2B merged on `main`, `outbox_event_due_idx` only) | `51a68ca2a54634525caebd698dcc43a0db2cf8b4` |
| Phase 2C (`V6__outbox_active_partial_index.sql` + 5 CI tests) | `ef91dc462503a4725ec430cbe79dd06f64e5f141` |

- Baseline runs used the exact read-only source tree of `51a68ca2…` (tree SHA
  `6ebeeb1da8a5e1c5062a6576ac5f200e57788173`, 156 files). Phase 2C commit `ef91dc46…` (tree SHA
  `e472f37c32d4f63a554b87de989e9b58e49143e6`, 160 files) merged to `main` at
  `4a8ae576ee204fbe5be28bbd63364f5ffd6fd655`.
- **Traceability note**: The exact same frozen 5-file patch (SHA256
  `5a7d25dd762c0712fca763f43f4417cc7b842b6faf24707d001ad820a066e9d4`, zero `OutboxRelay.java`
  changes) was used across both the initial guardrail/write-cost/87-regression verification round
  and the subsequent clean-environment alternating paired retest of the 100k and long `SENT` prefix
  scenarios (run after three confirmed leftover high-CPU benchmark processes were terminated before
  the retest).
- **Environment**: Same-host Docker against real PostgreSQL 16.6 and real Kafka 3.9.0 (3 partitions,
  application pool max 16, default `outbox-delay=1s`, default `sent-writeback-batch-size=10`),
  using valid synthetic seeded backlogs in external heavy benchmarks kept outside regular CI.

### 1) Clean-environment alternating paired results (3 paired runs each)

Runs alternated baseline and Phase 2C (`B→2C`, `2C→B`, `B→2C`) to reduce order bias. All 6 100k
runs and all 6 long-prefix runs verified 0 missing and 0 duplicate events by `event_id`.

#### 100,000-event backlog (dual metrics: fixed ~60s window & full drain)

| Metric | Baseline `51a68ca2…` 3 runs (median) | Phase 2C `ef91dc46…` 3 runs (median) | Median change |
|---|---|---|---|
| ~60s fixed-window applied throughput (events/s) | 1041.3, 939.5, 982.2 (**982.2**) | 1618.2, 1622.4, 1624.2 (**1622.4**) | **+65.2%** *(Phase 2C finished early)* |
| Unfinished events at ~60s window end | 35900, 42250, 39500 (**39500**) | 0, 0, 0 (**0**) | — |
| Full-drain duration, first observed completion (s) | 96.2, 105.1, 101.5 (**101.5**) | 51.1, 53.0, 52.6 (**52.6**) | **-48.2%** (**1.93×**) |
| Full-drain applied throughput (events/s) | 1039.6, 951.4, 984.8 (**984.8**) | 1958.8, 1886.6, 1901.5 (**1901.5**) | **+93.1%** (**1.93×**) |
| In-window `claim()` transaction P50 (ms) | 15.00, 14.74, 14.69 (**14.74**) | 1.96, 2.13, 2.07 (**2.07**) | **7.12×** |
| In-window `claim()` transaction P95 (ms) | 33.21, 42.90, 37.27 (**37.27**) | 3.03, 3.28, 3.20 (**3.20**) | **11.66×** |
| In-window `claim()` transaction P99 (ms) | 42.04, 51.11, 46.15 (**46.15**) | 4.21, 4.21, 4.59 (**4.22**) | **10.95×** |

- **Late-stage behavior & cumulative context**: Baseline `claim()` P50 climbed from ~15 ms during
  the window to ~18–20 ms as a cumulative P50 across the full drain (not a separate tail-only
  sample), whereas Phase 2C stayed around ~2.0–2.1 ms and did not exhibit the same late-stage
  degradation across these three runs (this does **not** guarantee the planner will choose the
  partial index under every future data distribution or statistics state). Window-end Kafka
  consumer lag was `0` on all 6 runs. Relative to the original approximately 60-second 100k window
  baseline (`~46.2 events/s` on `f712f3b4…`), the Phase 2C observed fixed-window median
  (`1,622.4 events/s`) is approximately **35.1×** higher across historical benchmark rounds. The
  full-drain throughput of `1,901.5 events/s` is a separate metric.

#### Long historical `SENT` prefix (100,000 low-ID `SENT` + 20,000 new `PENDING`)

All 6 runs confirmed `100,000` historical `SENT` rows (`id 1..100000`) remained intact before and
after draining the `20,000` new `PENDING` rows (`id 100001..120000`, 1:1 `event_id` verified).

| Metric | Baseline `51a68ca2…` 3 runs (median) | Phase 2C `ef91dc46…` 3 runs (median) | Median change |
|---|---|---|---|
| Drain throughput (events/s) | 1374.7, 1441.8, 1450.9 (**1441.8**) | 1695.2, 1604.4, 1644.2 (**1644.2**) | **+14.0%** *(paired deltas: +320.5, +162.6, +193.3)* |
| Drain duration, first observed completion (s) | 14.55, 13.87, 13.78 (**13.87**) | 11.80, 12.47, 12.16 (**12.16**) | **-12.3%** |
| `claim()` transaction P50 (ms) | 5.28, 5.41, 5.13 (**5.28**) | 1.88, 2.00, 1.97 (**1.97**) | **2.68×** |

### 2) Write/maintenance cost and protection guardrails (same frozen patch `5a7d25dd…`)

- **Index write and maintenance cost (fixed load: 5,000 `INSERT` + 10,000 `UPDATE` on `outbox_event`)**:
  - WAL (`pg_wal_lsn_diff`, measuring the isolated cluster's LSN difference over the fixed load
    window, not an exact single-table WAL attribution): `8,326,552 → 9,037,272 bytes` (**`+8.5%`**).
  - Index size (`pg_relation_size` snapshot): `outbox_event_due_idx` unchanged
    (`8,192 → 114,688 bytes`); new `outbox_event_active_id_idx` grew `8,192 → 245,760 bytes`.
  - Bulk JDBC statement wall time: insert `51.65 → 55.69 ms`, claim update `81.62 → 74.92 ms`,
    sent update `77.35 → 79.12 ms`.
  - HOT update ratio (`delta(n_tup_hot_upd) / delta(n_tup_upd)`): `0.0%` on both baseline and
    Phase 2C (expected because `status` is indexed in both layouts).
- **Main transactions and HikariCP (20 TPS / 300 alternating transfers, limited-sample observations,
  3 runs each for no pre-seeded backlog and active recovery, default scheduling enabled)**:
  - 0% transfer failures and 0 HikariCP acquire timeouts across all runs. HikariCP
    `recordConnectionAcquiredNanos` reflects **all real borrowers on the application pool (max 16)**,
    not transfers alone. Guardrail thresholds: transfer P95 ≤ +10 ms, P99 ≤ +25 ms, acquire P95
    ≤ +5 ms, P99 ≤ +15 ms.
  - Deltas vs. baseline medians: no pre-seeded backlog transfer P95 `+0.780 ms`, P99 `-3.702 ms`;
    active recovery transfer P95 `+0.236 ms`, P99 `+0.648 ms` (all well within thresholds).
- **Inquiry scheduler fairness (10 due `PENDING` orders matching the real predicate, 3 runs each
  for no pre-seeded backlog and active drain, offline full match from `channel-sim` Tomcat access
  log `GET /channel/orders/...` arrival times)**:
  - 12/12 runs: 10/10 matched and 10/10 terminal (reaching a terminal state does **not** equate to
    all orders posting as succeeded). Guardrail thresholds: 100% terminal, P95 ≤ +1,500 ms, max
    ≤ +3,000 ms.
  - Deltas vs. baseline medians: no pre-seeded backlog P95 `+40.843 ms`, max `+40.393 ms`; active
    drain P95 `+71.134 ms`, max `+70.684 ms` (minimum observed remaining outbox backlog during
    first-inquiry observations was `99,710–99,890` with a net window reduction of `~330–490` events,
    confirming active concurrent drain).

### 3) Disclosed evidence boundaries

- **Completion timing**: Full-drain and long-prefix durations are **first observed completion times**
  polled at a 50 ms interval; query execution time and thread scheduling also contribute to
  observation error (50 ms is the polling interval, not a strict error upper bound).
- **Prior host contention**: Cleaning up the three leftover benchmark processes coincided with the
  disappearance of the earlier long-prefix regression on the clean host, but does **not** prove
  host CPU contention was the sole cause.
- **Clean-retest probe scope**: In the clean retest harness, the `SENT` write-back
  `JdbcTemplate.update` wrapper recorded `n=0` (production `flushSentSegment` uses a different JDBC
  path) and `kafka.send()`/`.get()` were recorded together in one completion timer; `n=0` must not
  be read as zero write-back cost.
- **Un-rerun suites**: The 87 regressions, write-cost measurement, main-transaction/HikariCP
  guardrails, and Tomcat `GET` inquiry guardrails were verified on the exact same frozen patch
  (`5a7d25dd…`) before the clean-environment 100k/prefix retest and were not re-run.

### Regular CI (Phase 2C) and next planned steps

- **Regular CI (`scripts/outbox-phase2c-regression.sh`)**: Runs 5 isolated PostgreSQL tests
  covering fresh V6 schema creation (preserving `outbox_event_due_idx`), V5-to-V6 Flyway upgrade
  with historical `SENT` data intact, long `SENT` prefix with `LIMIT` quota and global `id`
  ordering, exclusion of low-ID future `PENDING` / unexpired `CLAIMED` / `NEEDS_MANUAL_REPLAY`
  rows, and deterministic two-transaction `FOR UPDATE SKIP LOCKED` plus expired-lease takeover
  rejecting stale write-back. Enforced via strict JDK `DocumentBuilderFactory` Surefire XML parsing
  (`5/5`, `0 skipped`, `require_exact_once` in `Verdict`).
### 4) Negative experiment record: bounded async Kafka publishing (Phase 3A, not merged)

- **Hypothesis & scope**: Because post-Phase-2C profiling showed synchronous Kafka `.get()` waiting
  accounted for the largest remaining per-batch serial share, a bounded in-flight async publish
  candidate (`publish-max-in-flight = 10` vs. synchronous `1`, keeping `acks=all`,
  `enable.idempotence=true`, `walletId` partition keys, segmented `SENT` write-back, and all
  resource limits unchanged) was evaluated on a frozen binary with `103/103` correctness tests
  passing (`87` existing + `16` new fault/interrupt/timeout tests).
- **Pre-agreed gate & result**: On real `@Scheduled` alternating paired runs (`outbox-delay=1s`,
  3 pairs each), 10k full drain improved in `3/3` pairs (median `1,391.6 → 2,034.9 events/s`,
  `+46.2%`), but **100k full drain improved in only `1/3` pairs** (median `2,155.0 → 1,407.7 events/s`,
  `-34.7%`), failing the pre-agreed `3/3` paired improvement gate. Main-transaction and inquiry
  guardrails were therefore not executed under this gate.
- **Decision**: **Not merged.** Local async publish gains did not stably translate into sustained
  100k end-to-end throughput under the tested single-host conditions, and the exact root cause of
  the 100k reversal was not established. The experiment was archived separately and is **not** part
  of the public version's CI results or published performance figures; `main` remained at Phase 2C
  (`87` CI checks at that baseline).
