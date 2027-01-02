package io.topupledger.drills.m4;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.Http.Resp;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m4")
class M4ReconciliationDrills extends M4Base {

    @Test
    @Drill(milestone = "m4", scenario = "m4-03-manifest-mismatch-rejects-whole-file",
            title = "A file whose manifest count or total does not match its content is refused as a whole",
            injectionPoint = "channel settlement file: manifest count +1 / manifest total +5")
    void manifestMismatch() {
        long wallet = env.api.createWallet(CLIENT);
        String a = pendingOrder(wallet, 1_000);
        String b = pendingOrder(wallet, 2_000);
        channelSucceeds(a);
        deliverCallback(a);
        channelSucceeds(b);
        deliverCallback(b);

        report.step("File with 2 records but a manifest that says 3");
        report.observe("file", env.simApi.generateSettlement(channel, day, Map.of("manifestCountDelta", 1))
                .lines().toList());
        Resp r1 = importFile(channel, day);
        assertThat(r1.status()).isEqualTo(201);
        assertThat(r1.body().get("batch").get("status").asText()).isEqualTo("REJECTED");
        assertThat(r1.body().get("batch").get("rejectReason").asText()).startsWith("MANIFEST_COUNT_MISMATCH");
        assertThat(r1.body().get("judgmentCount").asLong()).isZero();
        long rejected1 = r1.body().get("batch").get("batchId").asLong();

        report.step("File with 2 records but a manifest total that is 5 too high");
        env.simApi.generateSettlement(channel, day, Map.of("manifestTotalDelta", 5));
        Resp r2 = importFile(channel, day);
        assertThat(r2.body().get("batch").get("status").asText()).isEqualTo("REJECTED");
        assertThat(r2.body().get("batch").get("rejectReason").asText()).startsWith("MANIFEST_TOTAL_MISMATCH");

        report.step("Neither file produced a judgment or a stored line; a rejected batch cannot be rejudged");
        assertThat(report.query("rejected batches",
                "SELECT status, reject_reason, manifest_count, actual_count, manifest_total, actual_total, "
                        + "(SELECT COUNT(*) FROM recon_judgment j WHERE j.batch_id = b.id) AS judgments, "
                        + "(SELECT COUNT(*) FROM recon_file_line l WHERE l.batch_id = b.id) AS lines "
                        + "FROM recon_batch b WHERE channel = ? ORDER BY id", channel))
                .hasSize(2).allSatisfy(row -> assertThat(row).containsEntry("status", "REJECTED")
                        .containsEntry("judgments", 0L).containsEntry("lines", 0L));
        Resp rj = rejudge(rejected1);
        assertThat(rj.status()).isEqualTo(409);
        assertThat(rj.code()).isEqualTo("BATCH_REJECTED");

        report.step("The channel then sends a consistent file: accepted, both orders MATCHED");
        env.simApi.generateSettlement(channel, day, null);
        long ok = importNew(channel, day);
        assertThat(typeOf(ok, a)).isEqualTo("MATCHED");
        assertThat(typeOf(ok, b)).isEqualTo("MATCHED");
        assertThat(env.db.row("SELECT supersedes_batch_id FROM recon_batch WHERE id = ?", ok)
                .get("supersedes_batch_id")).as("a rejected batch is not something to supersede").isNull();
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-04-duplicate-in-file-one-primary-judgment",
            title = "A reference repeated inside the file gives one DUPLICATE judgment; every original line is kept",
            injectionPoint = "channel settlement file: one record written 3 times")
    void duplicateInFile() {
        long wallet = env.api.createWallet(CLIENT);
        String dup = pendingOrder(wallet, 1_000);
        String plain = pendingOrder(wallet, 2_000);
        channelSucceeds(dup);
        deliverCallback(dup);
        channelSucceeds(plain);
        deliverCallback(plain);

        report.step("The channel writes the first order three times (manifest consistent: 4 records, 5000)");
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(dup, null, null, false, 3)), null));
        long batch = importNew(channel, day);

        assertThat(report.query("judgments of the batch",
                "SELECT merchant_reference, judgment_type, direction FROM recon_judgment WHERE batch_id = ? "
                        + "ORDER BY id", batch)).hasSize(2);
        assertThat(typeOf(batch, dup)).isEqualTo("DUPLICATE");
        assertThat(typeOf(batch, plain)).isEqualTo("MATCHED");
        assertThat(report.query("original lines kept as evidence",
                "SELECT line_no, raw FROM recon_file_line WHERE batch_id = ? AND merchant_reference = ? "
                        + "ORDER BY line_no", batch, dup)).hasSize(3);

        report.step("The judgment detail endpoint returns the three original lines");
        long id = ((Number) judgment(batch, dup).get("id")).longValue();
        Resp detail = env.api.get(CLIENT, OPS + "/judgments/" + id);
        assertThat(detail.status()).isEqualTo(200);
        assertThat(detail.body().get("fileLines")).hasSize(3);

        report.step("DUPLICATE is settled: an explicit rejudge after the cutoff does not touch it");
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        Resp rj = rejudge(batch);
        assertThat(rj.body().get("reviewed").asInt()).isZero();
        assertThat(typeOf(batch, dup)).isEqualTo("DUPLICATE");
        assertThat(env.db.count("SELECT COUNT(*) FROM recon_judgment_history h JOIN recon_judgment j "
                + "ON j.id = h.judgment_id WHERE j.batch_id = ?", batch)).isZero();
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-05-callback-after-midnight-belongs-to-previous-day",
            title = "A success callback that arrives after UTC midnight is attributed and matched to the previous day",
            injectionPoint = "simulated channel: late callback across UTC midnight")
    void callbackAfterMidnight() {
        long wallet = env.api.createWallet(CLIENT);
        LocalDate next = day.plusDays(1);

        report.step("23:50 UTC on day D: order created; 23:55: the channel completes it; the callback is delayed");
        env.clock.set(at(day, 23, 50));
        String ref = pendingOrder(wallet, 4_200);
        env.clock.set(at(day, 23, 55));
        channelSucceeds(ref);

        report.step("00:10 UTC on day D+1: the callback finally arrives");
        env.clock.set(at(next, 0, 10));
        deliverCallback(ref);
        Map<String, Object> order = report.query("order timestamps",
                "SELECT status, channel_completed_at, confirmation_received_at FROM topup_order "
                        + "WHERE merchant_reference = ?", ref).get(0);
        assertThat(String.valueOf(order.get("channel_completed_at"))).startsWith(day.toString());
        assertThat(String.valueOf(order.get("confirmation_received_at"))).startsWith(next.toString());

        report.step("The D file (built by the channel from its own completion times) contains the order -> MATCHED in D");
        env.simApi.generateSettlement(channel, day, null);
        long batchD = importNew(channel, day);
        assertThat(typeOf(batchD, ref)).isEqualTo("MATCHED");

        report.step("The D+1 file is empty and D+1 does not own the order: no judgment there, even after its cutoff");
        env.simApi.generateSettlement(channel, next, null);
        env.simApi.settlementReady(channel, next);
        env.clock.set(afterCutoff(next));
        long batchNext = importNew(channel, next);
        assertThat(judgment(batchNext, ref)).isNull();
        assertThat(report.query("judgments for the order",
                "SELECT b.settlement_day, j.judgment_type, j.direction FROM recon_judgment j JOIN recon_batch b "
                        + "ON b.id = j.batch_id WHERE j.merchant_reference = ?", ref)).hasSize(1);
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-06-rejudge-after-ready-marker-and-cutoff",
            title = "Explicit rejudge after the ready marker and the cutoff turns TIMING_PENDING into the "
                    + "missing-record types, adding only history",
            injectionPoint = "channel settlement file: one record omitted, one unknown record added")
    void rejudgeAfterCutoff() {
        long wallet = env.api.createWallet(CLIENT);
        String missingAtChannel = pendingOrder(wallet, 1_000);
        channelSucceeds(missingAtChannel);
        deliverCallback(missingAtChannel);
        String stale = pendingOrder(wallet, 2_000); // the channel never completes it
        String matched = pendingOrder(wallet, 3_000);
        channelSucceeds(matched);
        deliverCallback(matched);
        String unknown = "GHOST-" + channel;

        env.simApi.generateSettlement(channel, day, differences(
                List.of(adjustment(missingAtChannel, null, null, true, 1)),
                List.of(extra(unknown, "SIMTXN-GHOST", 700, at(day, 9, 0), 1))));
        report.step("Import on day D: three single-sided items are TIMING_PENDING");
        long batch = importNew(channel, day);
        assertThat(typeOf(batch, missingAtChannel)).isEqualTo("TIMING_PENDING");
        assertThat(typeOf(batch, stale)).isEqualTo("TIMING_PENDING");
        assertThat(typeOf(batch, unknown)).isEqualTo("TIMING_PENDING");
        assertThat(typeOf(batch, matched)).isEqualTo("MATCHED");
        Map<String, Object> before = reconCounts();
        report.observe("counts after import", before);

        report.step("D+1 is over but there is no ready marker: rejudge changes nothing");
        env.clock.set(afterCutoff(day));
        Resp noMarker = rejudge(batch);
        assertThat(noMarker.body().get("cutoffPassed").asBoolean()).isFalse();
        assertThat(noMarker.body().get("changed").asInt()).isZero();
        assertThat(reconCounts()).isEqualTo(before);

        report.step("Ready marker arrives; rejudge the same batch");
        env.simApi.settlementReady(channel, day);
        Resp r = rejudge(batch);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().get("cutoffPassed").asBoolean()).isTrue();
        assertThat(r.body().get("reviewed").asInt()).isEqualTo(3);
        assertThat(r.body().get("changed").asInt()).isEqualTo(3);
        assertThat(typeOf(batch, missingAtChannel)).isEqualTo("CHANNEL_RECORD_MISSING");
        assertThat(typeOf(batch, stale)).isEqualTo("STALE_PENDING");
        assertThat(typeOf(batch, unknown)).isEqualTo("INTERNAL_ORDER_MISSING");
        assertThat(typeOf(batch, matched)).isEqualTo("MATCHED");

        report.step("No new batch, no new primary judgment, exactly three new history rows");
        Map<String, Object> after = reconCounts();
        report.observe("counts after rejudge", after);
        assertThat(after.get("batches")).isEqualTo(before.get("batches"));
        assertThat(after.get("judgments")).isEqualTo(before.get("judgments"));
        assertThat((long) after.get("history")).isEqualTo((long) before.get("history") + 3);
        assertThat(report.query("history",
                "SELECT j.merchant_reference, h.old_type, h.new_type, h.old_direction, h.new_direction, h.reason "
                        + "FROM recon_judgment_history h JOIN recon_judgment j ON j.id = h.judgment_id "
                        + "WHERE j.batch_id = ? ORDER BY h.id", batch))
                .hasSize(3).allSatisfy(h -> assertThat(h).containsEntry("old_type", "TIMING_PENDING"));

        report.step("Rejudging again changes nothing and adds no history (STALE_PENDING is reviewed, stays)");
        Resp again = rejudge(batch);
        assertThat(again.body().get("reviewed").asInt()).isEqualTo(1);
        assertThat(again.body().get("changed").asInt()).isZero();
        assertThat(reconCounts()).isEqualTo(after);

        report.step("Tracking: close one difference with a note; the judgment itself is unchanged");
        long id = ((Number) judgment(batch, missingAtChannel).get("id")).longValue();
        Resp t = env.api.http().send("PUT", OPS + "/judgments/" + id + "/tracking",
                Map.of("X-Client-Id", CLIENT, "Authorization",
                        io.topupledger.drills.support.DrillConfig.opsBearer("operator-a")),
                Map.of("status", "CLOSED", "note", "raised with the channel"));
        assertThat(t.status()).isEqualTo(200);
        assertThat(judgment(batch, missingAtChannel)).containsEntry("tracking_status", "CLOSED")
                .containsEntry("judgment_type", "CHANNEL_RECORD_MISSING");
        assertThat(statusOf(stale)).as("nothing is booked automatically").isEqualTo("PENDING");
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-07-late-posting-then-rejudge-becomes-matched",
            title = "Channel success without internal posting becomes MATCHED on the same judgment after the "
                    + "late posting and a rejudge",
            injectionPoint = "simulated channel: callback withheld until after the import")
    void latePostingThenRejudge() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 2_500);
        channelSucceeds(ref); // the callback is withheld

        env.simApi.generateSettlement(channel, day, null);
        report.step("Import: the channel says success, the ledger has not posted");
        long batch = importNew(channel, day);
        Map<String, Object> first = judgment(batch, ref);
        assertThat(first).containsEntry("judgment_type", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED")
                .containsEntry("direction", "CHANNEL_ONLY").containsEntry("tracking_status", "OPEN");
        assertThat(env.api.balance(CLIENT, wallet)).as("reconciliation does not post for the ledger").isZero();
        assertThat(statusOf(ref)).isEqualTo("PENDING");

        report.step("Rejudge before anything changed: stays as it is, no history");
        assertThat(rejudge(batch).body().get("changed").asInt()).isZero();

        report.step("The late callback arrives and the ledger posts through its normal path");
        deliverCallback(ref);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(2_500);
        assertThat(typeOf(batch, ref)).as("nothing changes until an explicit rejudge")
                .isEqualTo("CHANNEL_SUCCESS_INTERNAL_NOT_POSTED");

        report.step("Explicit rejudge: same primary judgment, new type and direction, one history row");
        Map<String, Object> before = reconCounts();
        Resp r = rejudge(batch);
        assertThat(r.body().get("changed").asInt()).isEqualTo(1);
        Map<String, Object> second = judgment(batch, ref);
        assertThat(second.get("id")).isEqualTo(first.get("id"));
        assertThat(second).containsEntry("judgment_type", "MATCHED").containsEntry("direction", "BOTH")
                .containsEntry("tracking_status", "CLOSED");
        assertThat(reconCounts().get("judgments")).isEqualTo(before.get("judgments"));
        assertThat(reconCounts().get("batches")).isEqualTo(before.get("batches"));
        assertThat(report.query("history of the judgment",
                "SELECT old_type, new_type, old_direction, new_direction, reason, changed_at "
                        + "FROM recon_judgment_history WHERE judgment_id = ?", second.get("id")))
                .singleElement().satisfies(h -> assertThat(h)
                        .containsEntry("old_type", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED")
                        .containsEntry("new_type", "MATCHED")
                        .containsEntry("old_direction", "CHANNEL_ONLY").containsEntry("new_direction", "BOTH"));
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-08-same-file-again-and-correction-file",
            title = "The same file imported again creates nothing; a corrected file creates a new batch and "
                    + "keeps the old one",
            injectionPoint = "channel settlement file: first with a wrong amount, then corrected")
    void repeatAndCorrection() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 1_000);
        channelSucceeds(ref);
        deliverCallback(ref);
        String late = pendingOrder(wallet, 600);
        channelSucceeds(late); // callback withheld

        report.step("First file: wrong amount for one order");
        env.simApi.generateSettlement(channel, day, differences(List.of(adjustment(ref, 1_300L, null, false, 1)), null));
        long batch1 = importNew(channel, day);
        assertThat(typeOf(batch1, ref)).isEqualTo("AMOUNT_MISMATCH");
        assertThat(typeOf(batch1, late)).isEqualTo("CHANNEL_SUCCESS_INTERNAL_NOT_POSTED");
        Map<String, Object> afterFirst = reconCounts();

        report.step("Import the very same file twice more: 200, same batch, nothing new");
        for (int i = 0; i < 2; i++) {
            Resp again = importFile(channel, day);
            assertThat(again.status()).isEqualTo(200);
            assertThat(again.body().get("duplicateImport").asBoolean()).isTrue();
            assertThat(again.body().get("batch").get("batchId").asLong()).isEqualTo(batch1);
        }
        assertThat(reconCounts()).isEqualTo(afterFirst);

        report.step("AMOUNT_MISMATCH is settled: a rejudge does not review it");
        deliverCallback(late);
        Resp rj = rejudge(batch1);
        assertThat(rj.body().get("changed").asInt()).isEqualTo(1); // only the late posting
        assertThat(typeOf(batch1, ref)).isEqualTo("AMOUNT_MISMATCH");
        assertThat(typeOf(batch1, late)).isEqualTo("MATCHED");
        List<Map<String, Object>> oldJudgments = env.db.rows(
                "SELECT id, merchant_reference, judgment_type, direction, notes, updated_at FROM recon_judgment "
                        + "WHERE batch_id = ? ORDER BY id", batch1);
        long oldHistory = counts("recon_judgment_history");

        report.step("The channel sends a corrected file for the same day");
        env.simApi.generateSettlement(channel, day, null);
        long batch2 = importNew(channel, day);
        assertThat(batch2).isNotEqualTo(batch1);
        assertThat(typeOf(batch2, ref)).isEqualTo("MATCHED");
        assertThat(report.query("batches of the day",
                "SELECT id, status, supersedes_batch_id, superseded_by_batch_id, file_revision FROM recon_batch "
                        + "WHERE channel = ? ORDER BY id", channel))
                .satisfiesExactly(
                        b -> assertThat(b).containsEntry("status", "SUPERSEDED")
                                .containsEntry("superseded_by_batch_id", batch2),
                        b -> assertThat(b).containsEntry("status", "ACTIVE")
                                .containsEntry("supersedes_batch_id", batch1));

        report.step("The old batch, its judgments, lines and history are untouched and no longer rejudged");
        assertThat(env.db.rows(
                "SELECT id, merchant_reference, judgment_type, direction, notes, updated_at FROM recon_judgment "
                        + "WHERE batch_id = ? ORDER BY id", batch1)).isEqualTo(oldJudgments);
        assertThat(counts("recon_judgment_history")).isEqualTo(oldHistory);
        assertThat(env.db.count("SELECT COUNT(*) FROM recon_file_line WHERE batch_id = ?", batch1)).isEqualTo(2);
        Resp old = rejudge(batch1);
        assertThat(old.status()).isEqualTo(409);
        assertThat(old.code()).isEqualTo("BATCH_SUPERSEDED");

        report.step("Importing the corrected file again is also a no-op");
        Resp again2 = importFile(channel, day);
        assertThat(again2.status()).isEqualTo(200);
        assertThat(again2.body().get("batch").get("batchId").asLong()).isEqualTo(batch2);
        assertThat(counts("recon_batch")).isEqualTo((long) afterFirst.get("batches") + 1);
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-09-reversed-and-conflicted-orders-are-matched-with-notes",
            title = "A reversed top-up and a top-up with a contradictory callback on record are MATCHED, with notes",
            injectionPoint = "simulated channel: contradictory FAILED callback after success")
    void matchedWithNotes() {
        long wallet = env.api.createWallet(CLIENT);
        String reversed = pendingOrder(wallet, 1_000);
        channelSucceeds(reversed);
        deliverCallback(reversed);
        assertThat(env.api.post(CLIENT, key(), "/api/topups/" + topupId(reversed) + "/reversals", null)
                .body().get("status").asText()).isEqualTo("SUCCEEDED");

        String conflicted = pendingOrder(wallet, 2_000);
        channelSucceeds(conflicted);
        deliverCallback(conflicted);
        assertThat(env.simApi.callback(channel, conflicted, "FAILED", null, null, null, 2))
                .containsExactly("CONFLICT_RECORDED", "CONFLICT_RECORDED");

        String both = pendingOrder(wallet, 3_000);
        channelSucceeds(both);
        deliverCallback(both);
        assertThat(env.simApi.callback(channel, both, "SUCCEEDED", 3_333L, null, null, 1))
                .containsExactly("CONFLICT_RECORDED");
        assertThat(env.api.post(CLIENT, key(), "/api/topups/" + topupId(both) + "/reversals", null)
                .body().get("status").asText()).isEqualTo("SUCCEEDED");

        env.simApi.generateSettlement(channel, day, null);
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        long batch = importNew(channel, day);

        report.query("judgments",
                "SELECT merchant_reference, judgment_type, direction, notes, tracking_status FROM recon_judgment "
                        + "WHERE batch_id = ? ORDER BY id", batch);
        assertThat(judgment(batch, reversed)).containsEntry("judgment_type", "MATCHED")
                .containsEntry("notes", "INTERNALLY_REVERSED");
        assertThat(judgment(batch, conflicted)).containsEntry("judgment_type", "MATCHED")
                .containsEntry("notes", "CHANNEL_CONFLICT_ON_RECORD");
        assertThat(judgment(batch, both)).containsEntry("judgment_type", "MATCHED")
                .containsEntry("notes", "CHANNEL_CONFLICT_ON_RECORD,INTERNALLY_REVERSED");

        report.step("The API shows the notes as a list");
        Resp list = env.api.get(CLIENT, OPS + "/batches/" + batch + "/judgments?type=MATCHED");
        assertThat(list.status()).isEqualTo(200);
        assertThat(list.body()).hasSize(3);
        assertThat(texts(list.body().get(2).get("notes")))
                .containsExactly("CHANNEL_CONFLICT_ON_RECORD", "INTERNALLY_REVERSED");
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(2_000);
    }

    private List<Map<String, Object>> judgmentsAcrossDays(String ref) {
        return report.query("primary judgments of the order across batches",
                "SELECT b.settlement_day::text AS settlement_day, j.batch_id, j.judgment_type, j.direction, "
                        + "j.tracking_status FROM recon_judgment j JOIN recon_batch b ON b.id = j.batch_id "
                        + "WHERE j.merchant_reference = ? ORDER BY b.settlement_day", ref);
    }

    private List<Map<String, Object>> historyOf(long batchId, String ref) {
        return report.query("judgment history in batch " + batchId,
                "SELECT h.old_type, h.new_type, h.old_direction, h.new_direction, h.reason "
                        + "FROM recon_judgment_history h JOIN recon_judgment j ON j.id = h.judgment_id "
                        + "WHERE j.batch_id = ? AND j.merchant_reference = ? ORDER BY h.id", batchId, ref);
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-11-order-moves-to-next-day-and-is-matched-there",
            title = "A PENDING order judged in D whose late confirmation completes on D+1 leaves D and is MATCHED in D+1",
            injectionPoint = "simulated channel: order times out on day D, channel completes it on day D+1")
    void orderMovesToNextDayAndIsMatched() {
        long wallet = env.api.createWallet(CLIENT);
        LocalDate next = day.plusDays(1);

        report.step("23:50 UTC on day D: order created, no confirmation -> PENDING, owned by D (creation date)");
        env.clock.set(at(day, 23, 50));
        String ref = pendingOrder(wallet, 3_300);

        report.step("The D file has no record of it; import D -> TIMING_PENDING in the D batch");
        env.simApi.generateSettlement(channel, day, null);
        long batchD = importNew(channel, day);
        assertThat(typeOf(batchD, ref)).isEqualTo("TIMING_PENDING");
        assertThat(judgment(batchD, ref).get("direction")).isEqualTo("INTERNAL_ONLY");

        report.step("00:20 UTC on D+1: the channel completes the order; 00:25: the confirmation arrives");
        env.clock.set(at(next, 0, 20));
        channelSucceeds(ref);
        env.clock.set(at(next, 0, 25));
        deliverCallback(ref);
        assertThat(String.valueOf(report.query("order after the late confirmation",
                "SELECT status, created_at, channel_completed_at FROM topup_order WHERE merchant_reference = ?", ref)
                .get(0).get("channel_completed_at"))).startsWith(next.toString());
        Map<String, Object> ledgerBefore = ledgerFingerprint();

        report.step("Explicit rejudge of the D batch: the order now belongs to D+1 -> NO_LONGER_APPLICABLE, closed, "
                + "one history row");
        Resp r = rejudge(batchD);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().get("changed").asInt()).isEqualTo(1);
        assertThat(r.body().get("added").asInt()).isZero();
        Map<String, Object> inD = judgment(batchD, ref);
        assertThat(inD.get("judgment_type")).isEqualTo("NO_LONGER_APPLICABLE");
        assertThat(inD.get("tracking_status")).isEqualTo("CLOSED");
        List<Map<String, Object>> historyD = historyOf(batchD, ref);
        assertThat(historyD).hasSize(1);
        assertThat(historyD.get(0).get("old_type")).isEqualTo("TIMING_PENDING");
        assertThat(historyD.get(0).get("new_type")).isEqualTo("NO_LONGER_APPLICABLE");

        report.step("The D+1 file (built by the channel from its own completion times) contains the order; "
                + "import D+1 -> the same merchant_reference is MATCHED there");
        String file = env.simApi.generateSettlement(channel, next, null);
        assertThat(file).contains(ref);
        long batchNext = importNew(channel, next);
        Map<String, Object> inNext = judgment(batchNext, ref);
        assertThat(inNext).as("the D+1 batch must pick the order up").isNotNull();
        assertThat(inNext.get("judgment_type")).isEqualTo("MATCHED");
        assertThat(inNext.get("direction")).isEqualTo("BOTH");

        report.step("The order is in exactly two batches: closed in D, matched in D+1; a second rejudge changes nothing");
        assertThat(rejudge(batchD).body().get("changed").asInt()).isZero();
        Resp again = rejudge(batchNext);
        assertThat(again.body().get("changed").asInt()).isZero();
        assertThat(again.body().get("added").asInt()).isZero();
        List<Map<String, Object>> all = judgmentsAcrossDays(ref);
        assertThat(all).hasSize(2);
        assertThat(all.get(0).get("settlement_day")).isEqualTo(day.toString());
        assertThat(all.get(0).get("judgment_type")).isEqualTo("NO_LONGER_APPLICABLE");
        assertThat(all.get(1).get("settlement_day")).isEqualTo(next.toString());
        assertThat(all.get(1).get("judgment_type")).isEqualTo("MATCHED");
        assertThat(ledgerFingerprint()).isEqualTo(ledgerBefore);
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-12-next-day-imported-first-and-channel-omits-the-order",
            title = "D+1 is imported before the late confirmation and its file omits the order: "
                    + "the rejudge of D+1 adds the judgment, the order does not vanish between D and D+1",
            injectionPoint = "simulated channel: D+1 settlement file omits an order it completed on D+1; "
                    + "confirmation arrives after the D+1 import")
    void nextDayImportedFirstAndChannelOmitsTheOrder() {
        long wallet = env.api.createWallet(CLIENT);
        LocalDate next = day.plusDays(1);

        report.step("23:50 UTC on day D: order created, no confirmation -> PENDING, owned by D");
        env.clock.set(at(day, 23, 50));
        String ref = pendingOrder(wallet, 5_500);
        env.simApi.generateSettlement(channel, day, null);
        long batchD = importNew(channel, day);
        assertThat(typeOf(batchD, ref)).isEqualTo("TIMING_PENDING");

        report.step("D+1: another order completes and is confirmed normally (so the D+1 file is not empty)");
        env.clock.set(at(next, 0, 5));
        String other = pendingOrder(wallet, 700);
        channelSucceeds(other);
        deliverCallback(other);

        report.step("00:30 UTC on D+1: the channel completes the first order, but the confirmation does not arrive");
        env.clock.set(at(next, 0, 30));
        channelSucceeds(ref);
        assertThat(statusOf(ref)).isEqualTo("PENDING");

        report.step("The channel's D+1 file omits that order. D+1 is imported BEFORE the late confirmation: "
                + "the order is still PENDING and owned by D, so the D+1 batch has no judgment for it");
        String file = env.simApi.generateSettlement(channel, next,
                differences(List.of(adjustment(ref, null, null, true, 1)), null));
        report.observe("D+1 settlement file", file.lines().toList());
        assertThat(file).contains(other).doesNotContain(ref);
        long batchNext = importNew(channel, next);
        assertThat(typeOf(batchNext, other)).isEqualTo("MATCHED");
        assertThat(judgment(batchNext, ref)).isNull();

        report.step("01:00 UTC on D+1: the late success confirmation arrives; channel completion time is on D+1");
        env.clock.set(at(next, 1, 0));
        deliverCallback(ref);
        assertThat(String.valueOf(report.query("order after the late confirmation",
                "SELECT status, created_at, channel_completed_at FROM topup_order WHERE merchant_reference = ?", ref)
                .get(0).get("channel_completed_at"))).startsWith(next.toString());
        Map<String, Object> ledgerBefore = ledgerFingerprint();

        report.step("Rejudge D: the order left this day -> NO_LONGER_APPLICABLE, closed, one history row");
        Resp rd = rejudge(batchD);
        assertThat(rd.body().get("changed").asInt()).isEqualTo(1);
        assertThat(typeOf(batchD, ref)).isEqualTo("NO_LONGER_APPLICABLE");
        assertThat(judgment(batchD, ref).get("tracking_status")).isEqualTo("CLOSED");
        assertThat(historyOf(batchD, ref)).hasSize(1);
        report.observe("at this point the order is closed in D and not yet judged in D+1",
                judgmentsAcrossDays(ref));

        report.step("Ready marker for D+1 arrives and D+2 ends; explicit rejudge of the D+1 batch scans the orders "
                + "D+1 owns now and adds the missing primary judgment -> CHANNEL_RECORD_MISSING");
        env.simApi.settlementReady(channel, next);
        env.clock.set(afterCutoff(next));
        long batchesBefore = env.db.count("SELECT COUNT(*) FROM recon_batch WHERE channel = ?", channel);
        Resp rn = rejudge(batchNext);
        assertThat(rn.status()).isEqualTo(200);
        assertThat(rn.body().get("cutoffPassed").asBoolean()).isTrue();
        assertThat(rn.body().get("added").asInt()).isEqualTo(1);
        assertThat(rn.body().get("addedJudgments").get(0).get("merchantReference").asText()).isEqualTo(ref);
        Map<String, Object> inNext = judgment(batchNext, ref);
        assertThat(inNext).as("the order must not vanish between D and D+1").isNotNull();
        assertThat(inNext.get("judgment_type")).isEqualTo("CHANNEL_RECORD_MISSING");
        assertThat(inNext.get("direction")).isEqualTo("INTERNAL_ONLY");
        assertThat(inNext.get("tracking_status")).isEqualTo("OPEN");
        List<Map<String, Object>> historyNext = historyOf(batchNext, ref);
        assertThat(historyNext).hasSize(1);
        assertThat(historyNext.get(0).get("old_type")).isEqualTo("NONE");
        assertThat(historyNext.get(0).get("new_type")).isEqualTo("CHANNEL_RECORD_MISSING");
        assertThat(typeOf(batchNext, other)).as("settled judgments are left alone").isEqualTo("MATCHED");

        report.step("No new batch; one primary judgment per batch for the order; a second rejudge adds nothing");
        assertThat(env.db.count("SELECT COUNT(*) FROM recon_batch WHERE channel = ?", channel))
                .isEqualTo(batchesBefore);
        Resp again = rejudge(batchNext);
        assertThat(again.body().get("added").asInt()).isZero();
        assertThat(again.body().get("changed").asInt()).isZero();
        List<Map<String, Object>> all = judgmentsAcrossDays(ref);
        assertThat(all).hasSize(2);
        assertThat(all.get(0).get("settlement_day")).isEqualTo(day.toString());
        assertThat(all.get(0).get("judgment_type")).isEqualTo("NO_LONGER_APPLICABLE");
        assertThat(all.get(1).get("settlement_day")).isEqualTo(next.toString());
        assertThat(all.get(1).get("judgment_type")).isEqualTo("CHANNEL_RECORD_MISSING");
        assertThat(ledgerFingerprint()).as("reconciliation posted nothing").isEqualTo(ledgerBefore);
    }
}
