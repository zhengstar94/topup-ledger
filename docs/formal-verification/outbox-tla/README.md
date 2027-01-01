# Outbox Lease, Re-Claim, and Token Fencing — TLA+ / TLC Model

This directory contains a standalone, bounded TLA+ specification (`OutboxRelay.tla`) and 8 TLC
configuration files (`*.cfg`) modeling the transactional outbox relay and idempotent Kafka consumer
projection in `topup-ledger`.

- **Verified baseline**: `topup-ledger` **`v1.0.0`** (tree
  `b6cb27f86ce5cb5c4e4b83abc27bc7fdf598de6a`). Note: the `v1.0.1` functional fix focused on Kafka
  consumer error handling (plus its regression tests, CI gate, and docs) without changing the
  modeled Outbox relay logic; the new consumer error handler itself is outside the scope of this
  formal model.
- **Peak state space checked**: **10,624,183** generated states / **1,546,612** distinct states
  (`MaxAttempts = 5`, depth 45, 0 errors).

> **Scope and proof boundary**: Passing TLC proves only the stated safety and liveness properties
> for this **bounded abstract model** (1 event, 2 workers, `MaxAttempts ∈ {2, 5}`,
> `MaxReplays ∈ {0, 1}`, `MaxRedeliveries = 2`, PostgreSQL single-statement and single-transaction
> atomicity assumed as primitives, and explicit weak fairness assumptions for liveness). The model
> uses a single abstract message delivery slot and does not model a full Kafka queue, partition
> scheduling, or arbitrary numbers of concurrent events. It does **not** prove the entire payment
> system, JVM/network/broker internals, or consumer-side liveness under sustained database outages.
> In fact, refusing to assume consumer-side liveness in `P3` directly motivated the real
> PostgreSQL/Kafka fault experiment that led to the `v1.0.1` fail-closed consumer fix.

---

## 1. Properties Checked

| Property | Kind | Definition & Scope |
|---|---|---|
| **P1** (`OwnershipOK` + `LeaseFieldConsistency` + `SentMonotonic`) | Safety | Every successful send write-back (`SENT` or failure) must occur while the row is `CLAIMED` and the worker holds the current `dbToken`. Covers both lease-expiry takeover and cross-`OperatorReplay` stale write-backs. Once `SENT`, `status` never regresses. |
| **P2** (`activityCount <= 1` and `activityCount = 1 <=> consumedCount >= 1`) | Safety | Under broker-accept-then-timeout, consumer DB rollback, and uncommitted-offset redeliveries, the event produces at most one `wallet_activity` projection. (Single-transaction atomicity of `consumed_event` + `wallet_activity` is a PostgreSQL assumption.) |
| **P3** (`<> (status ∈ {"SENT", "NEEDS_MANUAL_REPLAY"})`) | Liveness | Within a single automatic recovery cycle (`MaxReplays = 0`), under weak fairness on claim/park, lease/backoff clocks, and external send/write-back completion (without forcing Kafka to stay online or succeed), the event eventually leaves active states. |

---

## 2. Recorded TLC Results

- **Original recorded toolchain**: Temurin JRE 21 (`21.0.13.1+2`), `tla2tools.jar` from the
  official TLA+ [`v1.8.0` release](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0)
  (internal build **TLC2 Version `2026.12.31.144741`**, `rev 7695719`, JAR SHA256
  `31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c`). Other TLC builds were not
  verified.

| Config | Purpose | Expected Outcome | Recorded Result | Generated | Distinct | Depth | Time |
|---|---|---|---|---:|---:|---:|---|
| `positive_safety_ma2.cfg` | P1, P2, `SentMonotonic` (`MaxAttempts=2`) | **PASS** | PASS | 1,273,993 | 192,638 | 27 | 3s |
| `positive_liveness_ma2.cfg` | P3 liveness (`MaxAttempts=2`, `MaxReplays=0`) | **PASS** | PASS | 82,461 | 13,958 | 17 | 1s |
| `positive_safety_ma5.cfg` | P1, P2, `SentMonotonic` (`MaxAttempts=5`, default config) | **PASS** | PASS | 10,624,183 | 1,546,612 | 45 | 16s |
| `positive_liveness_ma5.cfg` | P3 liveness (`MaxAttempts=5`, `MaxReplays=0`) | **PASS** | PASS | 514,641 | 79,296 | 26 | 5s |
| `negative_A.cfg` | Negative control (`EnforceTokenFencing=FALSE`, keeps `status="CLAIMED"`) | **FAIL** (`NegA_Inv` violated) | Violated (expected) | 618 | 289 | 7 | <1s |
| `negative_B.cfg` | Cross-replay negative control (`EnforceTokenFencing=FALSE`) | **FAIL** (`NegB_Inv` violated) | Violated (expected) | 15,858 | 4,486 | 11 | <1s |
| `negative_B_strict.cfg` | Cross-replay via lease-expiry `ClaimOrPark` park (`EnforceTokenFencing=FALSE`) | **FAIL** (`NegB_StrictInv` violated) | Violated (expected) | 27,907 | 7,312 | 11 | <1s |
| `witness_reachability.cfg` | Positive at-least-once reachability (`EnforceTokenFencing=TRUE`) | **FAIL** (`WitnessInv` negated invariant violated = witness found) | Witness found (expected) | 126,472 | 27,403 | 14 | 1s |

### Notes on Negative Controls, Witness, and TLC Outdegree
- **Negative controls (`negative_A`, `negative_B`, `negative_B_strict`)** are *expected to fail*:
  disabling only `dbToken = w.tok` (while keeping `status = "CLAIMED"`) produces concrete
  counterexamples where a stale worker overwrites an active claim both after lease expiry
  (`negative_A`, 6 states) and across `ClaimOrPark` lease-expiry park + `OperatorReplay` + re-claim
  (`negative_B_strict`, 11 states). Finding these counterexamples confirms that the model and
  monitor variables can detect the expected unauthorized write-back violations (the checks are
  non-vacuous); it is the **positive runs** above that verify P1, P2, and P3 hold within this
  bounded model and its stated assumptions.
- **Positive reachability witness (`witness_reachability`)** negates the target condition (`WitnessInv == ~witnessReached`), so an invariant violation is the *expected* proof of reachability: the 14-state trace shows the last automatic attempt accepted by Kafka → producer timeout → `NEEDS_MANUAL_REPLAY` → consumer projects (`activityCount = 1`) → `OperatorReplay` → new broker delivery → second consume (`consumedCount = 2`, `activityCount = 1`) → `SENT`.
- **Deadlock setting & `minimum outdegree 0`**: All `.cfg` files set `CHECK_DEADLOCK FALSE` because `SENT` and exhausted `NEEDS_MANUAL_REPLAY` are intended terminal states. In TLC `rev 7695719`, `minimum is 0` in outdegree output counts newly discovered (`unseenSuccessorStates`) children in the BFS tree rather than total graph outdegree; `KafkaDown` and `KafkaUpAction` are complementary in every state, and `P3` rules out stalling in active states (`PENDING` / `CLAIMED`).

---

## 3. Reproducing Locally

Download `tla2tools.jar` from the official TLA+
[`v1.8.0` release](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0) (verified JAR SHA256:
`31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c`) and run from this directory
with Java 21:

```bash
# Positive safety & liveness (MaxAttempts=2 and MaxAttempts=5) — all 4 should report "No error has been found."
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config positive_safety_ma2.cfg OutboxRelay.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config positive_liveness_ma2.cfg OutboxRelay.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config positive_safety_ma5.cfg OutboxRelay.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config positive_liveness_ma5.cfg OutboxRelay.tla

# Negative controls (token fencing disabled) — all 3 are EXPECTED to fail with counterexample traces
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config negative_A.cfg OutboxRelay.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config negative_B.cfg OutboxRelay.tla
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config negative_B_strict.cfg OutboxRelay.tla

# Positive at-least-once reachability witness — EXPECTED to violate WitnessInv and print the 14-state witness trace
java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -cleanup -deadlock -config witness_reachability.cfg OutboxRelay.tla
```
