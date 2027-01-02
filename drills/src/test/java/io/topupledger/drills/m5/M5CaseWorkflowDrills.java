package io.topupledger.drills.m5;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.topup.TopupInquiryJob;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The maker-checker workflow on reconciliation differences, driven over real HTTP by two operators. */
@Tag("m5")
class M5CaseWorkflowDrills extends M5Base {

    private String funded(long wallet, long amount) {
        String ref = pendingOrder(wallet, amount);
        channelSucceeds(ref);
        deliverCallback(ref);
        return ref;
    }

    /** Runs the two calls at the same moment and returns both answers. */
    private List<Resp> together(Callable<Resp> first, Callable<Resp> second) {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            List<Future<Resp>> futures = new ArrayList<>();
            for (Callable<Resp> call : List.of(first, second)) {
                futures.add(pool.submit(() -> {
                    barrier.await();
                    return call.call();
                }));
            }
            List<Resp> out = new ArrayList<>();
            for (Future<Resp> f : futures) {
                out.add(f.get());
            }
            return out;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-05-stale-version-and-concurrent-operators-get-409",
            title = "Two operators acting on the same case version: exactly one wins, the other gets 409 and "
                    + "overwrites nothing; every write needs the expected version",
            injectionPoint = "two real HTTP requests released at the same instant on the same case version")
    void optimisticLock() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = funded(wallet, 3_000);
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(ref, 3_010L, null, false, 1)), null));
        long batch = importNew(channel, day);
        long caseId = caseId(batch, ref);
        assertThat(caseVersion(caseId)).isEqualTo(1);

        report.step("A and B both claim version 1 at the same moment: one 200, one 409 CASE_VERSION_CONFLICT");
        List<Resp> claims = together(() -> claim(OP_A, caseId, 1), () -> claim(OP_B, caseId, 1));
        report.observe("concurrent claim answers", claims.stream().map(r -> r.status() + " " + r.raw()).toList());
        assertThat(claims).extracting(Resp::status).containsExactlyInAnyOrder(200, 409);
        Resp loser = claims.stream().filter(r -> r.status() == 409).findFirst().orElseThrow();
        assertThat(loser.code()).isEqualTo("CASE_VERSION_CONFLICT");
        String winner = claims.get(0).status() == 200 ? OP_A : OP_B;
        assertThat(caseRow(caseId)).containsEntry("claimed_by", winner).containsEntry("version", 2L)
                .containsEntry("case_status", "CLAIMED");
        assertThat(actions(caseId)).containsExactly("OPENED", "CLAIMED");

        report.step("Every action refuses an old version or a missing version and writes nothing");
        refused(note(OP_A, caseId, 1, "note on an old version"), 409, "CASE_VERSION_CONFLICT");
        refused(propose(OP_A, caseId, 1, "CHANNEL_FEE_DIFFERENCE", "EXT-1", "stale"), 409, "CASE_VERSION_CONFLICT");
        refused(act(OP_A, caseId, "claim", body()), 400, "EXPECTED_VERSION_REQUIRED");
        assertThat(caseVersion(caseId)).isEqualTo(2);

        long v = ok(propose(OP_A, caseId, 2, "CHANNEL_FEE_DIFFERENCE", "EXT-TICKET-2001", "fee of 10 kept by channel"),
                "PENDING_APPROVAL");
        refused(reject(OP_B, caseId, 2, "old version"), 409, "CASE_VERSION_CONFLICT");
        refused(approve(OP_B, caseId, 2), 409, "CASE_VERSION_CONFLICT");

        report.step("Checker B approves and checker C rejects the same pending version at the same moment: "
                + "one decision stands, the other gets 409");
        long pending = v;
        List<Resp> decisions = together(() -> approve(OP_B, caseId, pending),
                () -> reject("operator-c", caseId, pending, "evidence incomplete"));
        report.observe("concurrent approve/reject answers",
                decisions.stream().map(r -> r.status() + " " + r.raw()).toList());
        assertThat(decisions).extracting(Resp::status).containsExactlyInAnyOrder(200, 409);
        assertThat(decisions.stream().filter(r -> r.status() == 409).findFirst().orElseThrow().code())
                .isEqualTo("CASE_VERSION_CONFLICT");
        boolean approved = decisions.get(0).status() == 200;
        assertThat(caseRow(caseId)).containsEntry("version", pending + 1)
                .containsEntry("case_status", approved ? "RESOLVED_CLOSED" : "INVESTIGATING");
        List<Map<String, Object>> history = caseHistory(caseId);
        assertThat(history).hasSize(4);
        assertThat(history.get(3).get("action")).isEqualTo(approved ? "APPROVED" : "REJECTED");

        report.step("Whatever won, the case is then closed by two different people");
        if (!approved) {
            long v2 = ok(propose(OP_A, caseId, pending + 1, "CHANNEL_FEE_DIFFERENCE", "EXT-TICKET-2002", "resubmitted"),
                    "PENDING_APPROVAL");
            ok(approve(OP_B, caseId, v2), "RESOLVED_CLOSED");
        }
        assertThat(caseStatus(caseId)).isEqualTo("RESOLVED_CLOSED");
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-06-path-a-late-posting-stale-proposal-409-reject-resubmit-close",
            title = "Path A: proposal made before the ledger posted; the posting and a rejudge make the judgment "
                    + "MATCHED; the case is not closed for the checker, the old proposal gets 409, it is rejected, "
                    + "made again on the current judgment and closed by a second person",
            injectionPoint = "simulated channel: callback withheld; the order is confirmed later by the inquiry job")
    void pathA() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 2_500);
        channelSucceeds(ref); // the channel has the money, its callback never reaches the ledger
        env.simApi.generateSettlement(channel, day, null);
        long batch = importNew(channel, day);
        assertThat(judgmentRow(batch, ref)).containsEntry("judgment_type", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED")
                .containsEntry("judgment_version", 1L);
        long caseId = caseId(batch, ref);
        assertThat(caseStatus(caseId)).isEqualTo("OPEN");

        report.step("Operator A claims and proposes on judgment version 1, before the ledger has posted");
        long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
        v = ok(propose(OP_A, caseId, v, "INTERNAL_POSTING_EXPECTED", ref,
                "channel reports success; internal posting expected through the inquiry job"), "PENDING_APPROVAL");
        assertThat(caseRow(caseId)).containsEntry("maker_id", OP_A).containsEntry("proposal_judgment_version", 1L);
        assertThat(env.api.balance(CLIENT, wallet)).isZero();

        report.step("The top-up domain posts through its own mechanism: the inquiry job asks the channel and "
                + "applies the confirmation (one transaction: order, entries, balance, outbox)");
        env.clock.advance(Duration.ofSeconds(121));
        assertThat(env.bean(TopupInquiryJob.class).runOnce()).isGreaterThanOrEqualTo(1);
        assertThat(statusOf(ref)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(2_500);
        assertThat(report.query("posting made by the top-up domain",
                "SELECT e.direction, e.amount, t.type FROM ledger_entry e JOIN ledger_transaction t "
                        + "ON t.id = e.transaction_id WHERE e.business_id = ? ORDER BY e.id", ref)).hasSize(2);
        Map<String, Object> ledgerAfterPosting = ledgerContent();

        report.step("Explicit rejudge: the technical judgment becomes MATCHED (version 2); the case stays "
                + "PENDING_APPROVAL with the same version and proposal - the system does not close it for the checker");
        Map<String, Object> caseBeforeRejudge = caseRow(caseId);
        Resp r = rejudge(batch);
        assertThat(r.body().get("changed").asInt()).isEqualTo(1);
        assertThat(judgmentRow(batch, ref)).containsEntry("judgment_type", "MATCHED")
                .containsEntry("judgment_version", 2L).containsEntry("tracking_status", "OPEN");
        assertThat(caseRow(caseId)).isEqualTo(caseBeforeRejudge);
        assertThat(caseStatus(caseId)).isEqualTo("PENDING_APPROVAL");
        assertThat(actions(caseId)).containsExactly("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED", "SYSTEM_FACT_CHANGED");

        report.step("Operator B tries to approve the old proposal: 409 PROPOSAL_STALE, nothing written");
        Resp stale = approve(OP_B, caseId, v);
        report.observe("approval of the stale proposal", stale.status() + " " + stale.raw());
        refused(stale, 409, "PROPOSAL_STALE");
        assertThat(caseRow(caseId)).isEqualTo(caseBeforeRejudge);

        report.step("Operator B rejects it with a reason -> INVESTIGATING");
        refused(reject(OP_B, caseId, v, "  "), 400, "REASON_REQUIRED");
        v = ok(reject(OP_B, caseId, v, "the order was posted meanwhile; propose again on the current judgment"),
                "INVESTIGATING");

        report.step("Operator A proposes again on the current MATCHED judgment, citing the posting of the "
                + "original merchant_reference");
        v = ok(propose(OP_A, caseId, v, "INTERNAL_POSTING_COMPLETED", ref,
                "posted by the top-up domain after inquiry; judgment MATCHED"), "PENDING_APPROVAL");
        assertThat(caseRow(caseId)).containsEntry("maker_id", OP_A).containsEntry("proposal_judgment_version", 2L);

        report.step("Operator A tries to approve their own proposal: 403; operator B approves -> RESOLVED_CLOSED");
        Resp self = approve(OP_A, caseId, v);
        report.observe("self approval", self.status() + " " + self.raw());
        refused(self, 403, "SELF_APPROVAL_FORBIDDEN");
        assertThat(caseStatus(caseId)).isEqualTo("PENDING_APPROVAL");
        v = ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");

        List<Map<String, Object>> history = caseHistory(caseId);
        assertThat(history).extracting(h -> h.get("action")).containsExactly("OPENED", "CLAIMED",
                "PROPOSAL_SUBMITTED", "SYSTEM_FACT_CHANGED", "REJECTED", "PROPOSAL_SUBMITTED", "APPROVED");
        assertThat(history.get(2)).containsEntry("judgment_version", 1L).containsEntry("maker_id", OP_A)
                .containsEntry("classification", "INTERNAL_POSTING_EXPECTED");
        assertThat(history.get(3)).containsEntry("actor_type", "SYSTEM").containsEntry("judgment_type", "MATCHED")
                .containsEntry("judgment_version", 2L).containsEntry("old_status", "PENDING_APPROVAL")
                .containsEntry("new_status", "PENDING_APPROVAL");
        assertThat(history.get(4)).containsEntry("actor_id", OP_B).containsEntry("maker_id", OP_A)
                .containsEntry("classification", "INTERNAL_POSTING_EXPECTED");
        assertThat(history.get(6)).containsEntry("maker_id", OP_A).containsEntry("checker_id", OP_B)
                .containsEntry("approved_judgment_version", 2L).containsEntry("evidence_ref", ref)
                .containsEntry("judgment_type", "MATCHED");
        assertThat(history).allSatisfy(h -> assertThat(h.get("executed_db_role")).isEqualTo(RECON_ROLE));
        assertThat(report.query("the closed case", "SELECT case_status, version, resolution_maker_id, checker_id, "
                + "approved_judgment_version, resolution_classification, resolution_evidence_ref "
                + "FROM recon_case WHERE id = ?", caseId).get(0))
                .containsEntry("resolution_maker_id", OP_A).containsEntry("checker_id", OP_B)
                .containsEntry("approved_judgment_version", 2L).containsEntry("resolution_evidence_ref", ref);
        assertThat(ledgerContent()).as("case handling did not touch the ledger").isEqualTo(ledgerAfterPosting);
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-07-path-b-external-evidence-maker-change-close-reopen-close",
            title = "Path B: a difference closed on external evidence without touching the ledger or faking "
                    + "MATCHED; after a reject the second operator becomes the maker and the first one the checker; "
                    + "the closed case is reopened with a reason and closed again by two people",
            injectionPoint = "channel settlement file: changed amount and a record for an unknown order")
    void pathB() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = funded(wallet, 5_000);
        String ghost = "GHOST-" + channel + "-1";
        env.simApi.generateSettlement(channel, day, differences(List.of(adjustment(ref, 5_075L, null, false, 1)),
                List.of(extra(ghost, "SIMTXN-GHOST-B1", 900, at(day, 9, 0), 1))));
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        long batch = importNew(channel, day);
        assertThat(typeOf(batch, ref)).isEqualTo("AMOUNT_MISMATCH");
        assertThat(typeOf(batch, ghost)).isEqualTo("INTERNAL_ORDER_MISSING");
        Map<String, Object> ledgerBefore = ledgerContent();
        long balanceBefore = env.api.balance(CLIENT, wallet);

        for (String target : List.of(ref, ghost)) {
            String type = typeOf(batch, target);
            long caseId = caseId(batch, target);
            report.step(type + " (" + target + "): operator A claims, notes and proposes a structured external "
                    + "resolution; operator B rejects it with a reason");
            long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
            v = ok(note(OP_A, caseId, v, "channel statement requested"), "INVESTIGATING");
            v = ok(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-7001",
                    "difference confirmed on the channel statement; settled outside the ledger"), "PENDING_APPROVAL");
            refused(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-7001-B", "overwrite attempt"), 409,
                    "PROPOSAL_ALREADY_PENDING");
            v = ok(reject(OP_B, caseId, v, "voucher 7001 belongs to another day"), "INVESTIGATING");

            report.step(type + ": operator B makes the next proposal and is now the maker: B cannot approve it, "
                    + "A (the earlier maker) can");
            v = ok(propose(OP_B, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-7002",
                    "correct voucher attached; settled outside the ledger"), "PENDING_APPROVAL");
            assertThat(caseRow(caseId)).containsEntry("maker_id", OP_B);
            refused(approve(OP_B, caseId, v), 403, "SELF_APPROVAL_FORBIDDEN");
            v = ok(approve(OP_A, caseId, v), "RESOLVED_CLOSED");
            assertThat(caseRow(caseId)).containsEntry("resolution_maker_id", OP_B).containsEntry("checker_id", OP_A)
                    .containsEntry("resolution_evidence_ref", "EXT-VOUCHER-7002");

            report.step(type + ": the technical judgment is still " + type + " (version 1), not MATCHED");
            assertThat(judgmentRow(batch, target)).containsEntry("judgment_type", type)
                    .containsEntry("judgment_version", 1L);

            report.step(type + ": reopened with a reason, proposed by A and approved by B this time");
            refused(reopen(OP_A, caseId, v, ""), 400, "REASON_REQUIRED");
            v = ok(reopen(OP_A, caseId, v, "closed by mistake: the voucher amount was misread"), "REOPENED");
            v = ok(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-7003",
                    "voucher re-read; settled outside the ledger"), "PENDING_APPROVAL");
            refused(approve(OP_A, caseId, v), 403, "SELF_APPROVAL_FORBIDDEN");
            v = ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");

            List<Map<String, Object>> history = caseHistory(caseId);
            assertThat(history).extracting(h -> h.get("action")).containsExactly("OPENED", "CLAIMED", "NOTE_ADDED",
                    "PROPOSAL_SUBMITTED", "REJECTED", "PROPOSAL_SUBMITTED", "APPROVED", "REOPENED",
                    "PROPOSAL_SUBMITTED", "APPROVED");
            assertThat(history.get(6)).as("first approval keeps its own binding after the reopen")
                    .containsEntry("maker_id", OP_B).containsEntry("checker_id", OP_A)
                    .containsEntry("approved_judgment_version", 1L).containsEntry("evidence_ref", "EXT-VOUCHER-7002");
            assertThat(history.get(9)).containsEntry("maker_id", OP_A).containsEntry("checker_id", OP_B)
                    .containsEntry("approved_judgment_version", 1L).containsEntry("evidence_ref", "EXT-VOUCHER-7003");
            assertThat(history.get(7)).containsEntry("reason", "closed by mistake: the voucher amount was misread");
            assertThat(history).allSatisfy(h -> assertThat(h.get("judgment_type")).isEqualTo(type));
            assertThat(caseRow(caseId)).containsEntry("resolution_maker_id", OP_A).containsEntry("checker_id", OP_B)
                    .containsEntry("version", v);
            Resp viaApi = getCase(caseId);
            assertThat(viaApi.status()).isEqualTo(200);
            assertThat(viaApi.body().get("history")).hasSize(10);
            assertThat(viaApi.body().get("caseView").get("judgmentType").asText()).isEqualTo(type);
        }

        report.step("Entries, balances and orders are byte-for-byte unchanged; nothing was posted");
        assertThat(ledgerContent()).isEqualTo(ledgerBefore);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(balanceBefore).isEqualTo(5_000);
        assertThat(rejudge(batch).body().get("changed").asInt()).isZero();
        assertThat(typeOf(batch, ref)).isEqualTo("AMOUNT_MISMATCH");
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-08-two-lines-timing-pending-not-closable-system-close-kept",
            title = "Two lines: MATCHED at import has no case; an unclaimed difference that turns "
                    + "NO_LONGER_APPLICABLE is closed by the system as in M4; TIMING_PENDING can be looked at "
                    + "and claimed but not closed by hand",
            injectionPoint = "simulated channel: orders omitted from the file before the cutoff; late completion on D+1")
    void twoLines() {
        long wallet = env.api.createWallet(CLIENT);
        LocalDate next = day.plusDays(1);
        String matched = funded(wallet, 1_000);
        String omitted = funded(wallet, 1_100);
        env.clock.set(at(day, 23, 50));
        String crossing = pendingOrder(wallet, 1_200);
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(omitted, null, null, true, 1)), null));
        long batch = importNew(channel, day);
        assertThat(typeOf(batch, matched)).isEqualTo("MATCHED");
        assertThat(typeOf(batch, omitted)).isEqualTo("TIMING_PENDING");
        assertThat(typeOf(batch, crossing)).isEqualTo("TIMING_PENDING");

        report.step("MATCHED at import: no case at all; both TIMING_PENDING judgments have an OPEN case");
        assertThat(report.query("cases of the batch",
                "SELECT j.merchant_reference, j.judgment_type, c.case_status FROM recon_judgment j "
                        + "LEFT JOIN recon_case c ON c.judgment_id = j.id WHERE j.batch_id = ? ORDER BY j.id", batch))
                .hasSize(3).allSatisfy(row -> assertThat(row.get("case_status"))
                        .isEqualTo("MATCHED".equals(row.get("judgment_type")) ? null : "OPEN"));
        long omittedCase = caseId(batch, omitted);
        long crossingCase = caseId(batch, crossing);

        report.step("TIMING_PENDING can be read and claimed, but a proposal to close it is refused");
        Resp list = env.api.http().send("GET", CASES + "?judgmentType=TIMING_PENDING&batchId=" + batch, Map.of(), null);
        assertThat(list.status()).isEqualTo(200);
        assertThat(list.body()).hasSize(2);
        long v = ok(claim(OP_A, omittedCase, 1), "CLAIMED");
        Resp refusedClose = propose(OP_A, omittedCase, v, "NO_DIFFERENCE", "none", "looks fine, close it");
        report.observe("proposal to close a TIMING_PENDING difference", refusedClose.status() + " " + refusedClose.raw());
        refused(refusedClose, 409, "TIMING_PENDING_NOT_CLOSABLE");
        assertThat(caseRow(omittedCase)).containsEntry("case_status", "CLAIMED").containsEntry("version", v);
        refused(approve(OP_B, omittedCase, v), 409, "INVALID_CASE_TRANSITION");

        report.step("The unclaimed order completes on D+1; rejudge of D: NO_LONGER_APPLICABLE, closed by the "
                + "system without any operator (the M4 rule), tracking marker CLOSED");
        env.clock.set(at(next, 0, 20));
        channelSucceeds(crossing);
        env.clock.set(at(next, 0, 25));
        deliverCallback(crossing);
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(1);
        assertThat(judgmentRow(batch, crossing)).containsEntry("judgment_type", "NO_LONGER_APPLICABLE")
                .containsEntry("tracking_status", "CLOSED");
        assertThat(caseRow(crossingCase)).containsEntry("case_status", "SYSTEM_CLOSED").containsEntry("version", 2L);
        assertThat(caseRow(crossingCase).get("checker_id")).isNull();
        assertThat(caseRow(crossingCase).get("resolution_conclusion")).isNull();
        assertThat(caseHistory(crossingCase)).extracting(h -> h.get("action") + "/" + h.get("actor_type"))
                .containsExactly("OPENED/SYSTEM", "SYSTEM_CLOSED/SYSTEM");
        refused(claim(OP_A, crossingCase, 2), 409, "INVALID_CASE_TRANSITION");

        report.step("After the cutoff the claimed one becomes CHANNEL_RECORD_MISSING: the case stays CLAIMED "
                + "(system note only) and can now be closed by two people");
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(1);
        assertThat(judgmentRow(batch, omitted)).containsEntry("judgment_type", "CHANNEL_RECORD_MISSING")
                .containsEntry("judgment_version", 2L);
        assertThat(caseRow(omittedCase)).containsEntry("case_status", "CLAIMED").containsEntry("version", v);
        v = ok(propose(OP_A, omittedCase, v, "CHANNEL_CORRECTION_REQUESTED", "EXT-TICKET-8001",
                "channel confirmed the record is missing from its file; correction file requested"),
                "PENDING_APPROVAL");
        ok(approve(OP_B, omittedCase, v), "RESOLVED_CLOSED");
        assertThat(actions(omittedCase)).containsExactly("OPENED", "CLAIMED", "SYSTEM_FACT_CHANGED",
                "PROPOSAL_SUBMITTED", "APPROVED");
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-09-repeat-import-and-unchanged-rejudge-leave-the-case-alone",
            title = "Importing the same file again, or rejudging when nothing changed, leaves the case status, "
                    + "the pending proposal, the version and the history exactly as they were",
            injectionPoint = "same settlement file imported twice; rejudge without any new fact")
    void repeatImportAndUnchangedRejudge() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 1_500);
        channelSucceeds(ref);
        String other = pendingOrder(wallet, 1_600);
        channelSucceeds(other);
        env.simApi.generateSettlement(channel, day, null);
        long batch = importNew(channel, day);
        long caseId = caseId(batch, ref);
        long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
        v = ok(propose(OP_A, caseId, v, "INTERNAL_POSTING_EXPECTED", ref, "waiting for the confirmation"),
                "PENDING_APPROVAL");

        Map<String, Object> caseBefore = caseRow(caseId);
        List<Map<String, Object>> historyBefore = caseHistory(caseId);
        List<Map<String, Object>> allCasesBefore = env.db.rows("SELECT * FROM recon_case ORDER BY id");
        long historyCount = counts("recon_case_history");
        Map<String, Object> reconBefore = reconCounts();

        report.step("The same file again: 200 duplicateImport, no batch, no judgment, case untouched");
        Resp again = importFile(channel, day);
        assertThat(again.status()).isEqualTo(200);
        assertThat(again.body().get("duplicateImport").asBoolean()).isTrue();
        assertThat(again.body().get("batch").get("batchId").asLong()).isEqualTo(batch);

        report.step("Rejudge with no new fact: reviewed, nothing changed, case untouched");
        Resp r = rejudge(batch);
        assertThat(r.body().get("reviewed").asInt()).isEqualTo(2);
        assertThat(r.body().get("changed").asInt()).isZero();
        assertThat(rejudge(batch).body().get("changed").asInt()).isZero();

        assertThat(caseRow(caseId)).isEqualTo(caseBefore);
        assertThat(caseHistory(caseId)).isEqualTo(historyBefore);
        assertThat(env.db.rows("SELECT * FROM recon_case ORDER BY id")).isEqualTo(allCasesBefore);
        assertThat(counts("recon_case_history")).isEqualTo(historyCount);
        assertThat(reconCounts()).isEqualTo(reconBefore);
        assertThat(judgmentRow(batch, ref)).containsEntry("judgment_version", 1L);

        report.step("A change of a different judgment in the same batch does not touch this case either");
        deliverCallback(other);
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(1);
        assertThat(caseRow(caseId)).isEqualTo(caseBefore);
        assertThat(caseRow(caseId(batch, other))).containsEntry("case_status", "SYSTEM_CLOSED");

        report.step("The untouched proposal is still approvable by a second person");
        ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-10-closed-case-reopened-by-system-on-new-unresolved-difference",
            title = "A manually closed case is reopened by the system only when new facts make the judgment a "
                    + "different unresolved difference; when new facts settle it, it simply stays closed",
            injectionPoint = "simulated channel: after the case was closed the channel reports FAILED for one "
                    + "order and SUCCEEDED for another")
    void systemReopen() {
        long wallet = env.api.createWallet(CLIENT);
        String turnsFailed = pendingOrder(wallet, 2_000);
        channelSucceeds(turnsFailed);
        String turnsPosted = pendingOrder(wallet, 2_100);
        channelSucceeds(turnsPosted);
        env.simApi.generateSettlement(channel, day, null);
        long batch = importNew(channel, day);

        report.step("Both CHANNEL_SUCCESS_INTERNAL_NOT_POSTED differences are closed by maker A and checker B");
        long failedCase = caseId(batch, turnsFailed);
        long postedCase = caseId(batch, turnsPosted);
        for (long id : List.of(failedCase, postedCase)) {
            long v = ok(claim(OP_A, id, 1), "CLAIMED");
            v = ok(propose(OP_A, id, v, "CHANNEL_CONFIRMATION_REQUESTED", "EXT-TICKET-9001",
                    "channel asked to resend its confirmation"), "PENDING_APPROVAL");
            ok(approve(OP_B, id, v), "RESOLVED_CLOSED");
        }
        Map<String, Object> ledgerBefore = ledgerContent();

        report.step("Nothing new: a rejudge leaves both closed cases alone");
        assertThat(rejudge(batch).body().get("changed").asInt()).isZero();
        assertThat(caseStatus(failedCase)).isEqualTo("RESOLVED_CLOSED");

        report.step("The channel now reports FAILED for the first order and the confirmation for the second arrives");
        assertThat(env.simApi.callback(channel, turnsFailed, "FAILED", null, null, null, 1))
                .containsExactly("APPLIED_FAILED");
        deliverCallback(turnsPosted);
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(2);

        report.step("First: judgment STATUS_CONFLICT (unresolved) -> the system reopens the case; the earlier "
                + "approval stays in the history");
        assertThat(judgmentRow(batch, turnsFailed)).containsEntry("judgment_type", "STATUS_CONFLICT")
                .containsEntry("judgment_version", 2L);
        assertThat(caseRow(failedCase)).containsEntry("case_status", "REOPENED").containsEntry("version", 5L);
        List<Map<String, Object>> h = caseHistory(failedCase);
        assertThat(h).extracting(x -> x.get("action")).containsExactly("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED",
                "APPROVED", "SYSTEM_REOPENED");
        assertThat(h.get(4)).containsEntry("actor_type", "SYSTEM").containsEntry("old_status", "RESOLVED_CLOSED")
                .containsEntry("new_status", "REOPENED").containsEntry("judgment_type", "STATUS_CONFLICT");
        assertThat(h.get(3)).containsEntry("maker_id", OP_A).containsEntry("checker_id", OP_B)
                .containsEntry("approved_judgment_version", 1L);

        report.step("Second: judgment MATCHED (settled) -> stays RESOLVED_CLOSED, one system note, same version");
        assertThat(judgmentRow(batch, turnsPosted)).containsEntry("judgment_type", "MATCHED");
        assertThat(caseRow(postedCase)).containsEntry("case_status", "RESOLVED_CLOSED").containsEntry("version", 4L);
        assertThat(actions(postedCase)).containsExactly("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED", "APPROVED",
                "SYSTEM_FACT_CHANGED");

        report.step("The reopened case is closed again on the new judgment, by B as maker and A as checker");
        long v = ok(propose(OP_B, failedCase, 5, "CHANNEL_STATUS_DISPUTE", "EXT-TICKET-9002",
                "channel file says settled, channel status says failed; dispute raised"), "PENDING_APPROVAL");
        refused(approve(OP_B, failedCase, v), 403, "SELF_APPROVAL_FORBIDDEN");
        ok(approve(OP_A, failedCase, v), "RESOLVED_CLOSED");
        assertThat(caseRow(failedCase)).containsEntry("approved_judgment_version", 2L)
                .containsEntry("resolution_maker_id", OP_B).containsEntry("checker_id", OP_A);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", turnsFailed)).isZero();
        assertThat(ledgerBefore.get("entry_count")).isEqualTo(
                ((Number) ledgerContent().get("entry_count")).longValue() - 2);
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-11-transition-guards",
            title = "The server refuses every transition the state diagram does not have, a missing operator "
                    + "header, empty reasons, and the M4 tracking marker on a case in manual handling",
            injectionPoint = "real HTTP requests that should all be refused")
    void transitionGuards() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = funded(wallet, 6_000);
        String marker = funded(wallet, 6_100);
        env.simApi.generateSettlement(channel, day, differences(List.of(adjustment(ref, 6_001L, null, false, 1),
                adjustment(marker, 6_101L, null, false, 1)), null));
        long batch = importNew(channel, day);
        long caseId = caseId(batch, ref);

        report.step("OPEN: only a claim is possible");
        refused(note(OP_A, caseId, 1, "note before claim"), 409, "INVALID_CASE_TRANSITION");
        refused(propose(OP_A, caseId, 1, "EXTERNAL_WRITE_OFF", "EXT-1", "c"), 409, "INVALID_CASE_TRANSITION");
        refused(approve(OP_B, caseId, 1), 409, "INVALID_CASE_TRANSITION");
        refused(reject(OP_B, caseId, 1, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(reopen(OP_B, caseId, 1, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(claim(null, caseId, 1), 401, "OPS_AUTH_REQUIRED");
        refused(claim("bad operator!", caseId, 1), 403, "OPERATOR_IDENTITY_MISMATCH");
        refused(claim(OP_A, 999_999_999L, 1), 404, "CASE_NOT_FOUND");
        assertThat(actions(caseId)).containsExactly("OPENED");

        report.step("CLAIMED: no second claim, no approve/reject/reopen; a proposal needs all three fields");
        long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
        refused(claim(OP_B, caseId, v), 409, "INVALID_CASE_TRANSITION");
        refused(approve(OP_B, caseId, v), 409, "INVALID_CASE_TRANSITION");
        refused(reject(OP_B, caseId, v, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(reopen(OP_B, caseId, v, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(propose(OP_A, caseId, v, "lowercase", "EXT-1", "c"), 400, "INVALID_CLASSIFICATION");
        refused(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", " ", "c"), 400, "EVIDENCE_REQUIRED");
        refused(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-1", ""), 400, "CONCLUSION_REQUIRED");
        refused(note(OP_A, caseId, v, ""), 400, "NOTE_REQUIRED");

        report.step("PENDING_APPROVAL: no overwrite, no note, no reopen, no reject without a reason");
        v = ok(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-1", "settled outside"), "PENDING_APPROVAL");
        refused(propose(OP_B, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-VOUCHER-2", "overwrite"), 409,
                "PROPOSAL_ALREADY_PENDING");
        refused(note(OP_A, caseId, v, "note while pending"), 409, "INVALID_CASE_TRANSITION");
        refused(reopen(OP_B, caseId, v, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(reject(OP_B, caseId, v, null), 400, "REASON_REQUIRED");
        assertThat(caseRow(caseId)).containsEntry("proposal_evidence_ref", "EXT-VOUCHER-1").containsEntry("version", v);

        report.step("RESOLVED_CLOSED: only a reopen with a reason");
        v = ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");
        refused(approve(OP_B, caseId, v), 409, "INVALID_CASE_TRANSITION");
        refused(reject(OP_B, caseId, v, "r"), 409, "INVALID_CASE_TRANSITION");
        refused(propose(OP_A, caseId, v, "EXTERNAL_WRITE_OFF", "EXT-1", "c"), 409, "INVALID_CASE_TRANSITION");
        refused(claim(OP_A, caseId, v), 409, "INVALID_CASE_TRANSITION");
        refused(reopen(OP_B, caseId, v, "   "), 400, "REASON_REQUIRED");
        assertThat(actions(caseId)).containsExactly("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED", "APPROVED");

        report.step("The M4 tracking marker is not a way around the checker: frozen once the case is handled, "
                + "and on an unclaimed difference it never changes case_status");
        long judgmentId = ((Number) judgmentRow(batch, ref).get("id")).longValue();
        Map<String, String> trackingHeaders = Map.of("X-Client-Id", CLIENT,
                "Authorization", io.topupledger.drills.support.DrillConfig.opsBearer(OP_A));
        Resp frozen = env.api.http().send("PUT", OPS + "/judgments/" + judgmentId + "/tracking",
                trackingHeaders, Map.of("status", "CLOSED", "note", "try to close around the workflow"));
        refused(frozen, 409, "CASE_IN_MANUAL_HANDLING");
        long markerJudgment = ((Number) judgmentRow(batch, marker).get("id")).longValue();
        Resp marked = env.api.http().send("PUT", OPS + "/judgments/" + markerJudgment + "/tracking",
                trackingHeaders, Map.of("status", "CLOSED", "note", "raised with the channel"));
        assertThat(marked.status()).isEqualTo(200);
        assertThat(judgmentRow(batch, marker)).containsEntry("tracking_status", "CLOSED");
        assertThat(caseRow(caseId(batch, marker))).containsEntry("case_status", "OPEN").containsEntry("version", 1L);
        assertThat(report.query("unresolved cases by judgment type and case status",
                "SELECT j.judgment_type, c.case_status, COUNT(*) AS n FROM recon_case c JOIN recon_judgment j "
                        + "ON j.id = c.judgment_id WHERE j.batch_id = ? GROUP BY 1, 2 ORDER BY 1, 2", batch))
                .hasSize(2);
    }
}
