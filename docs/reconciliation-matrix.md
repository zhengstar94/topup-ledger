# Reconciliation judgment matrix

## 1. What reconciliation solves

At the end of a settlement day, a payment channel reports which top-ups it settled. Even when both
sides try to stay in sync, real-world failures create disagreements. For example, on a single
15.00 USD top-up:

- **Normal match**: both the channel file and the internal ledger show a `SUCCEEDED` 15.00 USD
  top-up → `MATCHED`.
- **Amount disagreement**: both sides have a single non-duplicate record with no channel transaction
  ID conflict, but the settled amount differs → `AMOUNT_MISMATCH`.
- **One-sided record**: only one side has a record of the order (the channel settled it with no
  internal order, or the ledger has a `PENDING` / `SUCCEEDED` order omitted from the channel file)
  → treated as `TIMING_PENDING` until the cutoff passes, then classified as a concrete
  missing-record difference (an internal `FAILED` order with no channel record is normal and
  produces no judgment, while a channel settlement against an internal `PENDING` order is reported
  immediately as `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED`).

Reconciliation compares the channel's settlement file for a UTC settlement day D against internal
top-up orders. It only detects, reports, and tracks differences. It never posts ledger entries, never
modifies an order or balance, and performs no real settlement or bank-statement booking.

## 2. How differences are judged

- **Matching key**: `(channel, merchant_reference)`.
- **Settlement day ownership**: a confirmed order (`SUCCEEDED` or `FAILED`) belongs to the UTC date
  of the channel's completion time (`channel_completed_at`); local receipt time plays no part. A
  `PENDING` order without a channel completion time belongs to the UTC date of its creation.
  Ownership is evaluated from the facts at the moment of judging.
- **Cutoff**: a single-sided record may be called missing only when **both** hold:
  1. the ledger has received the channel's ready marker for day D, and
  2. the current time is past the end of UTC day D+1 (i.e. `now >= D+2 00:00:00Z`).

  Before that, single-sided data is `TIMING_PENDING`. A file whose manifest validates says nothing
  about whether more records will follow.

### Order of evaluation

1. **Batch level.** Malformed file, or manifest count/total different from the content: the whole
   file is rejected (`recon_batch.status = REJECTED`), no line is stored, no judgment is produced.
2. **Duplicate inside the file.** A `(channel, merchant_reference)` that appears more than once gets
   one primary judgment `DUPLICATE`. All original lines are kept in `recon_file_line`. No line is
   picked for further matching.
3. **Exactly one file line.** No internal order → `TIMING_PENDING` / `INTERNAL_ORDER_MISSING`.
   Otherwise, in this order: both sides have a `channel_txn_id` and they differ → `TXN_ID_MISMATCH`
   (a missing internal txn id does not block matching); amounts differ → `AMOUNT_MISMATCH`; then by
   internal status: `SUCCEEDED` → `MATCHED`, `PENDING` → `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED`,
   `FAILED` → `STATUS_CONFLICT`.
4. **No file line, internal order owned by day D.** `SUCCEEDED` → `TIMING_PENDING` /
   `CHANNEL_RECORD_MISSING`; `PENDING` → `TIMING_PENDING` / `STALE_PENDING`; `FAILED` → no judgment.

Judgments follow the current facts. A historical `CHANNEL_CONFLICT` exception never decides the
type; it only adds the note `CHANNEL_CONFLICT_ON_RECORD`. A successful internal reversal adds the
note `INTERNALLY_REVERSED`. When the internal order is `FAILED` and the main judgment is
`TXN_ID_MISMATCH` or `AMOUNT_MISMATCH`, the note `INTERNAL_STATUS_FAILED` records that there is a
status conflict as well (internal `FAILED`, channel settled), so that information is not lost behind
the higher-priority type.

### Direction

Every judgment also carries which side holds a money record for the order:

| Direction | Meaning |
|---|---|
| `CHANNEL_ONLY` | The file has the order; the ledger has not posted it (no order, `PENDING`, or `FAILED`) |
| `INTERNAL_ONLY` | The ledger has an order owned by day D; the file has no line |
| `BOTH` | The file has the order and the ledger has posted it (`SUCCEEDED`) |

## 3. Full judgment matrix

The full 35-cell matrix is split into two compact tables below so every judgment enum remains
readable without horizontal scrolling. Cells show *before the cutoff* / *after the cutoff* when they
differ. "—" means no judgment.

### Table A: Single channel record (same amount or amount differs, 14 cells)

| Internal state | Same amount | Amount differs |
|---|---|---|
| No internal order | `TIMING_PENDING` / `INTERNAL_ORDER_MISSING` | `TIMING_PENDING` / `INTERNAL_ORDER_MISSING` ¹ |
| `PENDING` | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` | `AMOUNT_MISMATCH` |
| `PENDING`, conflict on record | `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` + note | `AMOUNT_MISMATCH` + note |
| `SUCCEEDED` | `MATCHED` | `AMOUNT_MISMATCH` |
| `SUCCEEDED`, reversed | `MATCHED` + `INTERNALLY_REVERSED` | `AMOUNT_MISMATCH` + note |
| `SUCCEEDED`, conflict on record | `MATCHED` + `CHANNEL_CONFLICT_ON_RECORD` | `AMOUNT_MISMATCH` + note |
| `FAILED` | `STATUS_CONFLICT` | `AMOUNT_MISMATCH` + `INTERNAL_STATUS_FAILED` ³ |

### Table B: Txn ID differs, no file record, or duplicated file lines (21 cells)

| Internal state | Txn ID differs | No file record | Record duplicated in file |
|---|---|---|---|
| No internal order | `TIMING_PENDING` / `INTERNAL_ORDER_MISSING` ¹ | — | `DUPLICATE` |
| `PENDING` | `TXN_ID_MISMATCH` ² | `TIMING_PENDING` / `STALE_PENDING` | `DUPLICATE` |
| `PENDING`, conflict on record | `TXN_ID_MISMATCH` ² + note | `TIMING_PENDING` / `STALE_PENDING` + note | `DUPLICATE` + note |
| `SUCCEEDED` | `TXN_ID_MISMATCH` | `TIMING_PENDING` / `CHANNEL_RECORD_MISSING` | `DUPLICATE` |
| `SUCCEEDED`, reversed | `TXN_ID_MISMATCH` + note | `TIMING_PENDING` / `CHANNEL_RECORD_MISSING` + note | `DUPLICATE` + note |
| `SUCCEEDED`, conflict on record | `TXN_ID_MISMATCH` + note | `TIMING_PENDING` / `CHANNEL_RECORD_MISSING` + note | `DUPLICATE` + note |
| `FAILED` | `TXN_ID_MISMATCH` + `INTERNAL_STATUS_FAILED` ³ | — | `DUPLICATE` |

¹ Without an internal order there is nothing to compare the amount or the txn id with; the record is
simply channel-only.
² A `PENDING` order has a `channel_txn_id` when the channel's acceptance answer reached the ledger.
If it has none, the txn id is not compared and the cell is judged under the same-amount or
amount-differs columns in Table A.
³ The txn id and the amount are compared before the status, so a `FAILED` order whose file line also
differs in txn id or amount is reported under that more specific type. The status conflict is kept
as the note `INTERNAL_STATUS_FAILED`.

## 4. Settlement files, revisions, and rejudging

### Settlement file format

The simulated channel builds a pipe-delimited (`|`) plain-text file from its own `SUCCEEDED` orders
on UTC day D (never derived from the ledger; original top-up settlements only, no channel refunds or
chargebacks). A separate endpoint answers whether all files for day D are complete (the ready
marker).

```text
H|SETTLEMENT|<channel>|<day>|<revision>
D|<merchant_reference>|<channel_txn_id>|<amount>|<currency>|<completed_at>
T|<record_count>|<total_amount>
```

| Record type | Meaning |
|---|---|
| `H` | Header: channel name, UTC settlement day, and file revision (generated numerically by the simulator; stored as a string by the parser without enforcing integer format) |
| `D` | Detail line: merchant reference, channel transaction ID, amount (minor unit), currency, and channel completion timestamp |
| `T` | Trailer (manifest): total `D` line count and sum of amounts used to validate the declared count and total amount |

Example (one 15.00 USD top-up settled on 2026-01-15):

```text
H|SETTLEMENT|SIMPAY|2026-01-15|1
D|TP-788016a9-7d45-4af8-ba31-610299444d2a|SIMTXN-1df711ab-d8a5-47b2-99ad-b1c7459074fd|1500|USD|2026-01-15T09:13:17.309559Z
T|1|1500
```

### Batches, corrections, and rejudging

- A batch is unique by `(channel, settlement_day, file_hash)` (SHA-256 of the file text). Importing
  the same file again returns the existing batch (HTTP 200) and creates nothing.
- A different valid file for the same day is a correction: it becomes a new `ACTIVE` batch that
  references the old one; the old batch is marked `SUPERSEDED` and keeps its lines, judgments and
  history. A rejected file never supersedes anything.
- One primary judgment per `(batch_id, channel, merchant_reference)` (unique constraint). Type,
  direction and notes may change; each real change writes one `recon_judgment_history` row with the
  old values, the new values, the time and the reason.
- `POST /api/ops/reconciliation/batches/{batchId}/rejudge` is the only thing that re-evaluates a
  batch. It does two things, both against the current facts:
  1. it reviews the batch's `TIMING_PENDING`, `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` and
     `STALE_PENDING` judgments; everything else is settled and is left alone;
  2. it scans the internal orders that the batch's settlement day owns **now** and that have no
     primary judgment in the batch yet, and adds one for each (see the next section).

  It never creates a batch. Superseded and rejected batches are refused with `409`.
- Tracking is `OPEN` / `CLOSED` plus a note. `MATCHED` starts `CLOSED`, everything else `OPEN`.
  For an **unclaimed** case, a rejudge that ends in `MATCHED` closes the item automatically
  (`SYSTEM_CLOSED`); once a case has entered manual handling, rejudge only updates the technical
  judgment and appends a `SYSTEM_FACT_CHANGED` history row. It never closes the case on behalf of a
  checker. Nothing is booked automatically.

### `NO_LONGER_APPLICABLE` and orders that move to another settlement day

A `PENDING` order has no channel completion time, so it is provisionally owned by the UTC date of
its creation, day D. If the D file has no line for it, the D batch holds an internal-only judgment
(`TIMING_PENDING`, or `STALE_PENDING` after the cutoff). When the confirmation arrives later, the
order is owned by the UTC date of the **channel's completion time**, which can be another day
(typically D+1). The same happens, without a change of day, when the order ends `FAILED`: a
`FAILED` order absent from the file is normal and needs no judgment.

**Old day.** On the next rejudge of the D batch the reviewed judgment has nothing to stand on any
more. It becomes `NO_LONGER_APPLICABLE`:

- only a rejudge produces this type, and only from a reviewed internal-only judgment;
- direction and notes are kept as they were; for an unclaimed case, tracking is set to `CLOSED`
  with the note `closed by rejudge` and the case moves to `SYSTEM_CLOSED` (if the case is already
  in manual handling, its status is left unchanged and a `SYSTEM_FACT_CHANGED` history row is
  appended instead);
- one `recon_judgment_history` row records the old type, the new type, the time and the reason;
- the judgment row itself stays in the D batch as the record of what was believed on D. It is not
  reviewed again (the type is not one of the three reviewable ones).

**New day.** The order must then be judged in the batch of the day that owns it now:

| Situation of the new day's batch | How the order is picked up |
|---|---|
| Not imported yet | At import. Import judges every file line and every internal order the day owns |
| Imported before the confirmation arrived, and its file has a line for the order | Already judged at import as `CHANNEL_SUCCESS_INTERNAL_NOT_POSTED` (the file line is matched by reference, whichever day owned the order then); the rejudge reviews it and it becomes `MATCHED` |
| Imported before the confirmation arrived, and its file has **no** line for the order | The batch has no judgment for the order. The rejudge's scan of "orders this day owns now without a primary judgment in this batch" adds one: `TIMING_PENDING` before that day's cutoff, `CHANNEL_RECORD_MISSING` after it (`STALE_PENDING` cannot occur here: a moved order is confirmed) |

A judgment added by a rejudge starts `OPEN` and gets one history row whose old type and old
direction are `NONE` and whose reason says that the order is owned by this day by the current facts
and had no judgment in the batch. The unique constraint on `(batch_id, channel,
merchant_reference)` still guarantees one primary judgment per batch.

Both steps happen only on an explicit rejudge of the respective batch; there is no scheduled
rejudge and rejudging one batch does not rejudge another. Between the two rejudges the order is
`NO_LONGER_APPLICABLE` in the old batch and not yet listed in the new one. Rejudge both batches
after a late confirmation crosses a day boundary.

## Verification

- Implementation: [Judge.java](../ledger-app/src/main/java/io/topupledger/reconciliation/Judge.java)
- Automated assertions: every matrix cell is verified by
  [M4MatrixDrills.java](../drills/src/test/java/io/topupledger/drills/m4/M4MatrixDrills.java)
  (`m4-01` before the cutoff, `m4-02` after it); orders moving across settlement days are verified
  by `m4-11` and `m4-12`.
