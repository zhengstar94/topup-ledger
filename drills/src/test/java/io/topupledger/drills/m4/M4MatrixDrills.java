package io.topupledger.drills.m4;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The judgment matrix of docs/reconciliation-matrix.md, one order (or one channel-only record) per
 * cell: 7 internal states x 5 channel-file situations, judged before the cutoff and after it.
 */
@Tag("m4")
class M4MatrixDrills extends M4Base {

    enum Row { NO_ORDER, PENDING, PENDING_CONFLICT, SUCCEEDED, SUCCEEDED_REVERSED, SUCCEEDED_CONFLICT, FAILED }

    enum Col { NO_RECORD, SAME_AMOUNT, AMOUNT_DIFFERS, DUPLICATE, TXN_ID_DIFFERS }

    private static final long AMOUNT = 1_000;

    private record Cell(Row row, Col col, String ref) {}

    /** The expected primary judgment of a cell; null means "no judgment is produced". */
    static String expected(Row row, Col col, boolean afterCutoff) {
        if (col == Col.NO_RECORD) {
            return switch (row) {
                case NO_ORDER, FAILED -> null;
                case PENDING, PENDING_CONFLICT -> afterCutoff ? "STALE_PENDING" : "TIMING_PENDING";
                default -> afterCutoff ? "CHANNEL_RECORD_MISSING" : "TIMING_PENDING";
            };
        }
        if (col == Col.DUPLICATE) {
            return "DUPLICATE";
        }
        if (row == Row.NO_ORDER) {
            // without an internal order there is nothing to compare the amount or the txn id with
            return afterCutoff ? "INTERNAL_ORDER_MISSING" : "TIMING_PENDING";
        }
        if (col == Col.TXN_ID_DIFFERS) {
            return "TXN_ID_MISMATCH";
        }
        if (col == Col.AMOUNT_DIFFERS) {
            return "AMOUNT_MISMATCH";
        }
        return switch (row) {
            case PENDING, PENDING_CONFLICT -> "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED";
            case FAILED -> "STATUS_CONFLICT";
            default -> "MATCHED";
        };
    }

    static String expectedDirection(Row row, Col col) {
        if (col == Col.NO_RECORD) {
            return "INTERNAL_ONLY";
        }
        return switch (row) {
            case SUCCEEDED, SUCCEEDED_REVERSED, SUCCEEDED_CONFLICT -> "BOTH";
            default -> "CHANNEL_ONLY";
        };
    }

    static String expectedNotes(Row row, Col col) {
        if (row == Row.FAILED && (col == Col.AMOUNT_DIFFERS || col == Col.TXN_ID_DIFFERS)) {
            // main judgment stays AMOUNT_MISMATCH / TXN_ID_MISMATCH; the status conflict is kept as a note
            return "INTERNAL_STATUS_FAILED";
        }
        return switch (row) {
            case PENDING_CONFLICT, SUCCEEDED_CONFLICT -> "CHANNEL_CONFLICT_ON_RECORD";
            case SUCCEEDED_REVERSED -> "INTERNALLY_REVERSED";
            default -> "";
        };
    }

    /** Builds the 35 cells on the current day and has the channel generate the file with the differences. */
    private List<Cell> buildCells() {
        long wallet = env.api.createWallet(CLIENT);
        List<Cell> cells = new ArrayList<>();
        List<Map<String, Object>> adjustments = new ArrayList<>();
        List<Map<String, Object>> extras = new ArrayList<>();
        int ghost = 0;
        for (Row row : Row.values()) {
            for (Col col : Col.values()) {
                String ref;
                if (row == Row.NO_ORDER) {
                    // a record for an order the ledger has never heard of
                    ref = "GHOST-" + channel + "-" + (++ghost);
                    if (col != Col.NO_RECORD) {
                        extras.add(extra(ref, "SIMTXN-GHOST-" + ghost, AMOUNT, at(day, 9, 0),
                                col == Col.DUPLICATE ? 2 : 1));
                    }
                } else {
                    ref = pendingOrder(wallet, AMOUNT);
                    // The channel's own truth is "succeeded" for every order here; what differs is what
                    // the ledger was told and what the channel writes into the file.
                    channelSucceeds(ref);
                    switch (row) {
                        case PENDING -> { }
                        case PENDING_CONFLICT -> assertThat(env.simApi.callback(channel, ref, "SUCCEEDED",
                                AMOUNT + 7, null, null, 1)).containsExactly("CONFLICT_RECORDED");
                        case SUCCEEDED -> deliverCallback(ref);
                        case SUCCEEDED_REVERSED -> {
                            deliverCallback(ref);
                            var rev = env.api.post(CLIENT, key(), "/api/topups/" + topupId(ref) + "/reversals", null);
                            assertThat(rev.status()).isEqualTo(201);
                            assertThat(rev.body().get("status").asText()).isEqualTo("SUCCEEDED");
                        }
                        case SUCCEEDED_CONFLICT -> {
                            deliverCallback(ref);
                            assertThat(env.simApi.callback(channel, ref, "FAILED", null, null, null, 1))
                                    .containsExactly("CONFLICT_RECORDED");
                        }
                        case FAILED -> assertThat(env.simApi.callback(channel, ref, "FAILED", null, null, null, 1))
                                .containsExactly("APPLIED_FAILED");
                        default -> throw new IllegalStateException();
                    }
                    switch (col) {
                        case NO_RECORD -> adjustments.add(adjustment(ref, null, null, true, 1));
                        case SAME_AMOUNT -> { }
                        case AMOUNT_DIFFERS -> adjustments.add(adjustment(ref, AMOUNT + 50, null, false, 1));
                        case DUPLICATE -> adjustments.add(adjustment(ref, null, null, false, 2));
                        case TXN_ID_DIFFERS -> adjustments.add(adjustment(ref, null, "SIMTXN-OTHER-" + ref, false, 1));
                        default -> throw new IllegalStateException();
                    }
                }
                cells.add(new Cell(row, col, ref));
            }
        }
        String file = env.simApi.generateSettlement(channel, day, differences(adjustments, extras));
        report.observe("settlement file generated by the channel", file.lines().toList());
        report.query("internal orders of the channel by state",
                "SELECT status, COUNT(*) FROM topup_order WHERE channel = ? GROUP BY status ORDER BY status", channel);
        return cells;
    }

    private void assertCells(long batchId, List<Cell> cells, boolean afterCutoff, String phase) {
        SoftAssertions soft = new SoftAssertions();
        List<String> table = new ArrayList<>();
        int judged = 0;
        for (Cell c : cells) {
            Map<String, Object> j = judgment(batchId, c.ref());
            String want = expected(c.row(), c.col(), afterCutoff);
            String got = j == null ? null : (String) j.get("judgment_type");
            soft.assertThat(got).as("%s cell %s x %s (%s)", phase, c.row(), c.col(), c.ref()).isEqualTo(want);
            if (j != null) {
                judged++;
                soft.assertThat(j.get("direction")).as("%s direction %s x %s", phase, c.row(), c.col())
                        .isEqualTo(expectedDirection(c.row(), c.col()));
                soft.assertThat(j.get("notes")).as("%s notes %s x %s", phase, c.row(), c.col())
                        .isEqualTo(expectedNotes(c.row(), c.col()));
            }
            table.add(String.format("%-18s x %-14s -> %s%s", c.row(), c.col(), got == null ? "(no judgment)" : got,
                    j == null || "".equals(j.get("notes")) ? "" : " [" + j.get("notes") + "]"));
        }
        report.observe("matrix " + phase + " (measured)", table);
        soft.assertThat(env.db.count("SELECT COUNT(*) FROM recon_judgment WHERE batch_id = ?", batchId))
                .as("%s: no judgment beyond the matrix cells", phase).isEqualTo(judged);
        soft.assertAll();
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-01-matrix-before-cutoff",
            title = "Every cell of the judgment matrix, judged before the cutoff",
            injectionPoint = "channel settlement file with known differences")
    void matrixBeforeCutoff() {
        report.step("Build one order per matrix cell on day D; the channel generates the D file with known "
                + "differences (omitted records, changed amounts, duplicated lines, changed txn ids, unknown orders)");
        List<Cell> cells = buildCells();
        Map<String, Object> ledgerBefore = ledgerFingerprint();

        report.step("Import the file on day D: no ready marker, D+1 not over -> single-sided data is TIMING_PENDING");
        long batch = importNew(channel, day);
        assertCells(batch, cells, false, "before cutoff, no ready marker");

        report.step("Ready marker arrives but D+1 is not over: a rejudge changes nothing");
        env.simApi.settlementReady(channel, day);
        env.clock.set(at(day.plusDays(1), 23, 59));
        var r1 = rejudge(batch);
        assertThat(r1.status()).isEqualTo(200);
        assertThat(r1.body().get("readyMarkerReceived").asBoolean()).isTrue();
        assertThat(r1.body().get("cutoffPassed").asBoolean()).isFalse();
        assertThat(r1.body().get("changed").asInt()).isZero();
        assertCells(batch, cells, false, "ready marker received, D+1 not over");

        report.step("Reconciliation changed nothing in the ledger");
        assertThat(ledgerFingerprint()).isEqualTo(ledgerBefore);
        report.observe("ledger fingerprint before and after", List.of(ledgerBefore, ledgerFingerprint()));
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-02-matrix-after-cutoff",
            title = "Every cell of the judgment matrix, judged after the cutoff",
            injectionPoint = "channel settlement file with known differences")
    void matrixAfterCutoff() {
        report.step("Build one order per matrix cell on day D; the channel generates the D file with known differences");
        List<Cell> cells = buildCells();
        Map<String, Object> ledgerBefore = ledgerFingerprint();

        report.step("D+1 is over but the channel has not sent the ready marker: still before the cutoff");
        env.clock.set(afterCutoff(day));
        long batch = importNew(channel, day);
        assertCells(batch, cells, false, "D+1 over, no ready marker");

        report.step("Ready marker arrives; explicit rejudge -> single-sided data becomes the missing-record types");
        env.simApi.settlementReady(channel, day);
        var r = rejudge(batch);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().get("cutoffPassed").asBoolean()).isTrue();
        assertCells(batch, cells, true, "after cutoff (rejudged)");

        report.step("A corrected copy of the same file imported after the cutoff is judged from scratch "
                + "with the same result");
        Map<String, Object> diffs = new LinkedHashMap<>();
        List<Map<String, Object>> adjustments = new ArrayList<>();
        List<Map<String, Object>> extras = new ArrayList<>();
        int ghost = 0;
        for (Cell c : cells) {
            if (c.row() == Row.NO_ORDER) {
                ghost++;
                if (c.col() != Col.NO_RECORD) {
                    extras.add(extra(c.ref(), "SIMTXN-GHOST-" + ghost, AMOUNT, at(day, 9, 0),
                            c.col() == Col.DUPLICATE ? 2 : 1));
                }
                continue;
            }
            switch (c.col()) {
                case NO_RECORD -> adjustments.add(adjustment(c.ref(), null, null, true, 1));
                case AMOUNT_DIFFERS -> adjustments.add(adjustment(c.ref(), AMOUNT + 50, null, false, 1));
                case DUPLICATE -> adjustments.add(adjustment(c.ref(), null, null, false, 2));
                case TXN_ID_DIFFERS -> adjustments.add(adjustment(c.ref(), null, "SIMTXN-OTHER-" + c.ref(), false, 1));
                default -> { }
            }
        }
        diffs.put("adjustments", adjustments);
        diffs.put("extraRecords", extras);
        env.simApi.generateSettlement(channel, day, diffs); // revision 2: other header, same records
        long batch2 = importNew(channel, day);
        assertThat(batch2).isNotEqualTo(batch);
        assertCells(batch2, cells, true, "after cutoff (first judgment of a new batch)");

        assertThat(ledgerFingerprint()).isEqualTo(ledgerBefore);
    }
}
