package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.Http.Resp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Lightweight correctness regressions for batch reconciliation writes.
 * Runs against a fresh real PostgreSQL database created by {@link DrillEnv}; it does not alter
 * the 53 milestone drills or the 28 global audit checks. Fault injection uses owner-only triggers
 * and sequences; {@code ledger_app} / {@code ledger_recon_app} privileges are never relaxed.
 *
 * <p>Duplicate-{@code merchant_reference} / RETURNING set-mismatch rejection inside the batch
 * INSERT path is an internal defensive check that cannot be forced without changing production
 * code or mocking JDBC, so it is not covered here. File-level duplicate lines remain covered by
 * the existing M4 drill {@code m4-04-duplicate-in-file-one-primary-judgment}.
 */
@Tag("reconcile-batch-regression")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ReconcileBatchRegressionTests {

    private static final String CLIENT = "special-client";
    private static final String OPS = "/api/ops/reconciliation";
    private static final String CASES = OPS + "/cases";
    private static final String OP_A = "operator-a";
    private static final String RECON_ROLE = DrillConfig.RECON_USER;

    private static DrillEnv env;
    private static String databaseName;

    @BeforeAll
    static void start() {
        env = DrillEnv.start();
        databaseName = env.db.database();
        System.out.println("SPECIAL_REGRESSION_DB=" + databaseName);
    }

    @AfterAll
    static void stop() {
        if (env != null) {
            env.close();
        }
        if (databaseName != null) {
            JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(
                    DrillConfig.jdbcUrl("postgres"), DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD));
            admin.execute("DROP DATABASE IF EXISTS " + databaseName + " WITH (FORCE)");
            System.out.println("SPECIAL_REGRESSION_DB_DROPPED=" + databaseName);
        }
    }

    @Test
    @Order(1)
    void batchJudgmentsAssociateByMerchantReference() {
        // SettlementFile strict amount validation: zero, negative, and overflowing sums must be MALFORMED_FILE.
        LocalDate sampleDay = LocalDate.of(2030, 3, 10);
        String header = "H|SETTLEMENT|CH-VAL|" + sampleDay + "|rev-1\n";
        var zeroAmt = io.topupledger.reconciliation.SettlementFile.parse(
                header + "D|REF-0|TX-0|0|USD|2030-03-10T10:00:00Z\nT|1|0", "CH-VAL", sampleDay);
        assertThat(zeroAmt.rejectReason()).startsWith("MALFORMED_FILE:");
        var negAmt = io.topupledger.reconciliation.SettlementFile.parse(
                header + "D|REF-N|TX-N|-50|USD|2030-03-10T10:00:00Z\nT|1|-50", "CH-VAL", sampleDay);
        assertThat(negAmt.rejectReason()).startsWith("MALFORMED_FILE:");
        var overflowAmt = io.topupledger.reconciliation.SettlementFile.parse(
                header
                        + "D|REF-1|TX-1|" + Long.MAX_VALUE + "|USD|2030-03-10T10:00:00Z\n"
                        + "D|REF-2|TX-2|1|USD|2030-03-10T10:01:00Z\n"
                        + "T|2|" + Long.MAX_VALUE,
                "CH-VAL", sampleDay);
        assertThat(overflowAmt.rejectReason()).startsWith("MALFORMED_FILE:");

        String channel = env.newChannel();
        LocalDate day = freshDay(1);
        long wallet = env.api.createWallet(CLIENT);

        String matched = funded(wallet, channel, 2_000);
        String mismatch = funded(wallet, channel, 3_000);
        String missingInternal = "MISSING-INT-" + UUID.randomUUID().toString().substring(0, 8);
        Instant completedAt = day.atTime(11, 0).toInstant(ZoneOffset.UTC);

        env.simApi.generateSettlement(channel, day, differences(
                List.of(adjustment(mismatch, 3_010L, null, false, 1)),
                List.of(extra(missingInternal, "TXN-" + missingInternal, 1_500L, completedAt, 1))));
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));

        long batchId = importNew(channel, day);

        Map<String, Object> matchedJ = judgmentRow(batchId, matched);
        assertThat(matchedJ.get("judgment_type")).isEqualTo("MATCHED");
        assertThat(matchedJ.get("executed_db_role")).isEqualTo(RECON_ROLE);
        assertThat(caseIdOrNull(batchId, matched)).isNull();

        Map<String, Object> mismatchJ = judgmentRow(batchId, mismatch);
        assertThat(mismatchJ.get("judgment_type")).isEqualTo("AMOUNT_MISMATCH");
        assertThat(mismatchJ.get("executed_db_role")).isEqualTo(RECON_ROLE);
        long mismatchCase = caseId(batchId, mismatch);
        Map<String, Object> mismatchCaseRow = caseRow(mismatchCase);
        assertThat(mismatchCaseRow.get("case_status")).isEqualTo("OPEN");
        assertThat(mismatchCaseRow.get("executed_db_role")).isEqualTo(RECON_ROLE);
        List<Map<String, Object>> mismatchHist = caseHistory(mismatchCase);
        assertThat(mismatchHist).extracting(h -> h.get("action")).containsExactly("OPENED");
        assertThat(mismatchHist).allSatisfy(h -> {
            assertThat(h.get("executed_db_role")).isEqualTo(RECON_ROLE);
            assertHistoryMatchesJudgment(h, mismatchJ, mismatch);
        });

        Map<String, Object> missingJ = judgmentRow(batchId, missingInternal);
        assertThat(missingJ.get("judgment_type")).isEqualTo("INTERNAL_ORDER_MISSING");
        assertThat(missingJ.get("executed_db_role")).isEqualTo(RECON_ROLE);
        long missingCase = caseId(batchId, missingInternal);
        assertThat(caseRow(missingCase).get("case_status")).isEqualTo("OPEN");
        List<Map<String, Object>> missingHist = caseHistory(missingCase);
        assertThat(missingHist).extracting(h -> h.get("action")).containsExactly("OPENED");
        assertThat(missingHist).allSatisfy(h -> assertHistoryMatchesJudgment(h, missingJ, missingInternal));

        // No cross-wiring: each merchant_reference maps to exactly one primary judgment.
        List<Map<String, Object>> all = env.db.rows(
                "SELECT merchant_reference, judgment_type FROM recon_judgment WHERE batch_id = ? "
                        + "ORDER BY merchant_reference",
                batchId);
        Map<String, String> byRef = new TreeMap<>();
        for (Map<String, Object> row : all) {
            String ref = String.valueOf(row.get("merchant_reference"));
            assertThat(byRef.put(ref, String.valueOf(row.get("judgment_type"))))
                    .as("duplicate judgment for %s", ref)
                    .isNull();
        }
        assertThat(byRef)
                .containsEntry(matched, "MATCHED")
                .containsEntry(mismatch, "AMOUNT_MISMATCH")
                .containsEntry(missingInternal, "INTERNAL_ORDER_MISSING");

        Long batchRole = env.db.count(
                "SELECT COUNT(*) FROM recon_batch WHERE id = ? AND executed_db_role = ?", batchId, RECON_ROLE);
        assertThat(batchRole).isEqualTo(1L);

        System.out.println("SPECIAL_REGRESSION_OK association refs=" + byRef.size()
                + " batchId=" + batchId + " role=" + RECON_ROLE);
    }

    @Test
    @Order(2)
    void rejudgeAddsJudgmentsWithHistoryAndCases() {
        String channel = env.newChannel();
        LocalDate day = freshDay(2);
        long wallet = env.api.createWallet(CLIENT);
        Instant completedAt = day.atTime(11, 0).toInstant(ZoneOffset.UTC);
        Instant createdAt = day.atTime(10, 0).toInstant(ZoneOffset.UTC);

        int matchedN = 40;
        int addedN = 12;
        JdbcTemplate owner = env.db.owner();
        seedMatchedOrdersAndFile(owner, channel, day, wallet, completedAt, createdAt, matchedN, "ADD");
        env.clock.set(afterCutoff(day));
        long batchId = importNew(channel, day);
        assertThat(env.db.count("SELECT COUNT(*) FROM recon_judgment WHERE batch_id = ?", batchId))
                .isEqualTo(matchedN);

        List<Object[]> missingOrders = new ArrayList<>();
        for (int i = 0; i < addedN; i++) {
            String ref = "ADD-MISS-" + i;
            missingOrders.add(new Object[] {
                    CLIENT, "idem-" + ref, wallet, channel, ref, 2_000L + i, "USD", "SUCCEEDED",
                    "TXN-" + ref, java.sql.Timestamp.from(completedAt), java.sql.Timestamp.from(completedAt),
                    false, java.sql.Timestamp.from(createdAt), java.sql.Timestamp.from(createdAt)
            });
        }
        owner.batchUpdate(
                """
                INSERT INTO topup_order (
                    client_id, idempotency_key, wallet_id, channel, merchant_reference, amount, currency,
                    status, channel_txn_id, channel_completed_at, confirmation_received_at, needs_inquiry,
                    created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                missingOrders);

        Resp rejudge = env.api.post(CLIENT, null, OPS + "/batches/" + batchId + "/rejudge", null);
        assertThat(rejudge.status()).as("rejudge %s", rejudge.raw()).isEqualTo(200);
        int added = rejudge.body().get("added").asInt();
        assertThat(added).isEqualTo(addedN);
        assertThat(rejudge.body().get("readyMarkerReceived").asBoolean()).isTrue();
        assertThat(rejudge.body().get("cutoffPassed").asBoolean()).isTrue();

        for (int i = 0; i < addedN; i++) {
            String ref = "ADD-MISS-" + i;
            Map<String, Object> j = judgmentRow(batchId, ref);
            assertThat(j.get("judgment_type")).as(ref).isEqualTo("CHANNEL_RECORD_MISSING");
            assertThat(((Number) j.get("judgment_version")).longValue()).as(ref).isEqualTo(1L);
            assertThat(j.get("executed_db_role")).as(ref).isEqualTo(RECON_ROLE);

            long judgmentId = ((Number) j.get("id")).longValue();
            List<Map<String, Object>> jh = env.db.rows(
                    """
                    SELECT old_type, new_type, reason, new_version, executed_db_role
                      FROM recon_judgment_history WHERE judgment_id = ? ORDER BY id
                    """,
                    judgmentId);
            assertThat(jh).as(ref).hasSize(1);
            assertThat(jh.get(0).get("old_type")).isEqualTo("NONE");
            assertThat(jh.get(0).get("new_type")).isEqualTo("CHANNEL_RECORD_MISSING");
            assertThat(((Number) jh.get(0).get("new_version")).longValue()).isEqualTo(1L);
            String reason = String.valueOf(jh.get(0).get("reason"));
            assertThat(reason).contains("readyMarkerReceived=true").contains("cutoffPassed=true");
            assertThat(jh.get(0).get("executed_db_role")).isEqualTo(RECON_ROLE);

            long caseId = caseId(batchId, ref);
            Map<String, Object> c = caseRow(caseId);
            assertThat(c.get("case_status")).isEqualTo("OPEN");
            assertThat(c.get("executed_db_role")).isEqualTo(RECON_ROLE);
            List<Map<String, Object>> ch = caseHistory(caseId);
            assertThat(ch).extracting(h -> h.get("action")).containsExactly("OPENED");
            assertThat(ch).allSatisfy(h -> assertThat(h.get("executed_db_role")).isEqualTo(RECON_ROLE));
        }

        assertThat(env.db.count("SELECT COUNT(*) FROM recon_judgment WHERE batch_id = ?", batchId))
                .isEqualTo(matchedN + addedN);
        System.out.println("SPECIAL_REGRESSION_OK rejudge_added matched=" + matchedN + " added=" + added
                + " batchId=" + batchId);
    }

    @Test
    @Order(3)
    void firstImportRollsBackAfterRealWrites() {
        String channel = env.newChannel();
        LocalDate day = freshDay(3);
        long wallet = env.api.createWallet(CLIENT);
        Instant completedAt = day.atTime(11, 0).toInstant(ZoneOffset.UTC);
        Instant createdAt = day.atTime(10, 0).toInstant(ZoneOffset.UTC);
        int n = 80;
        JdbcTemplate owner = env.db.owner();
        seedMatchedOrdersAndFile(owner, channel, day, wallet, completedAt, createdAt, n, "IMP");
        env.clock.set(afterCutoff(day));

        prepareEvidenceSequences(owner);
        installFailTrigger(owner, "IMP-%", 25, channel, day);
        Resp r;
        try {
            r = importFile(channel, day);
        } finally {
            dropFailTrigger(owner);
        }
        assertThat(r.status()).as("import failure body %s", r.raw()).isGreaterThanOrEqualTo(400);

        long seenBatchId = evidenceValue(owner, "special_reg_ev_batch_id");
        long seenLines = evidenceValue(owner, "special_reg_ev_file_lines");
        long seenJudgmentsBeforeFail = evidenceValue(owner, "special_reg_ev_judgments");
        assertThat(seenBatchId).as("fault must observe a batch id written in the failed tx").isGreaterThan(0);
        assertThat(seenLines).as("fault must observe file lines written before judgment failure")
                .isGreaterThan(0);
        assertThat(seenJudgmentsBeforeFail).as("fault fires after some judgments were attempted")
                .isGreaterThanOrEqualTo(25);

        // Independent transaction on a fresh connection: nothing from the failed import remains.
        openIndependent();
        try {
            JdbcTemplate indep = independentJdbc();
            TransactionTemplate tx = independentTx();
            Long batches = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_batch WHERE channel = ?", Long.class, channel));
            Long lines = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_file_line fl JOIN recon_batch b ON b.id = fl.batch_id "
                            + "WHERE b.channel = ?",
                    Long.class, channel));
            Long judgments = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_judgment j JOIN recon_batch b ON b.id = j.batch_id "
                            + "WHERE b.channel = ?",
                    Long.class, channel));
            Long cases = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                            + "JOIN recon_batch b ON b.id = j.batch_id WHERE b.channel = ?",
                    Long.class, channel));
            assertThat(batches).isZero();
            assertThat(lines).isZero();
            assertThat(judgments).isZero();
            assertThat(cases).isZero();
            Long stillThere = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_batch WHERE id = ?", Long.class, seenBatchId));
            assertThat(stillThere).isZero();
        } finally {
            closeIndependent();
        }

        System.out.println("SPECIAL_REGRESSION_OK import_rollback channel=" + channel
                + " seenBatchId=" + seenBatchId + " seenLines=" + seenLines
                + " seenJudgmentsBeforeFail=" + seenJudgmentsBeforeFail);
    }

    @Test
    @Order(4)
    void supersedeRollsBackAfterOldBatchUpdateAndNewBatchInsert() {
        String channel = env.newChannel();
        LocalDate day = freshDay(4);
        long wallet = env.api.createWallet(CLIENT);
        Instant completedAt = day.atTime(11, 0).toInstant(ZoneOffset.UTC);

        String matched = funded(wallet, channel, 2_500);
        String mismatch = funded(wallet, channel, 4_000);
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(mismatch, 4_050L, null, false, 1)), null));
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        long originalBatchId = importNew(channel, day);

        long caseId = caseId(originalBatchId, mismatch);
        long v = claim(OP_A, caseId, 1);
        v = propose(OP_A, caseId, v, "CHANNEL_FEE_DIFFERENCE", "EXT-SPECIAL-1",
                "channel kept a fee; awaiting checker");
        assertThat(caseStatus(caseId)).isEqualTo("PENDING_APPROVAL");

        Map<String, Object> caseSnap = caseRow(caseId);
        List<Map<String, Object>> caseHistSnap = caseHistory(caseId);
        List<Map<String, Object>> judgmentSnap = env.db.rows(
                """
                SELECT merchant_reference, judgment_type, judgment_version, tracking_status, executed_db_role
                  FROM recon_judgment WHERE batch_id = ? ORDER BY merchant_reference
                """,
                originalBatchId);
        List<Map<String, Object>> proposalSnap = List.of(Map.of(
                "case_status", caseSnap.get("case_status"),
                "maker_id", caseSnap.get("maker_id"),
                "proposal_judgment_version", caseSnap.get("proposal_judgment_version"),
                "proposal_classification", caseSnap.get("proposal_classification"),
                "proposal_evidence_ref", caseSnap.get("proposal_evidence_ref"),
                "proposal_conclusion", caseSnap.get("proposal_conclusion"),
                "version", caseSnap.get("version"),
                "executed_db_role", caseSnap.get("executed_db_role")));
        assertThat(proposalSnap.get(0).get("case_status")).isEqualTo("PENDING_APPROVAL");
        assertThat(proposalSnap.get(0).get("maker_id")).isEqualTo(OP_A);
        assertThat(proposalSnap.get(0).get("proposal_classification")).isEqualTo("CHANNEL_FEE_DIFFERENCE");
        assertThat(caseHistSnap).extracting(h -> h.get("action"))
                .contains("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED");

        // Revision file: change the mismatched amount so the hash differs and supersede runs.
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(mismatch, 4_060L, null, false, 1)), null));

        JdbcTemplate owner = env.db.owner();
        prepareEvidenceSequences(owner);
        // Fail on the first judgment row of the new ACTIVE batch. By then insertActive has already
        // marked the old batch SUPERSEDED and inserted the new ACTIVE batch, and file lines exist.
        installFailTriggerAfterCount(owner, 0, channel, day);

        Resp r;
        try {
            r = importFile(channel, day);
        } finally {
            dropFailTrigger(owner);
        }
        assertThat(r.status()).as("supersede failure body %s", r.raw()).isGreaterThanOrEqualTo(400);

        long seenOldStatusFlag = evidenceValue(owner, "special_reg_ev_old_superseded");
        long seenNewBatchId = evidenceValue(owner, "special_reg_ev_batch_id");
        long seenSupersededBy = evidenceValue(owner, "special_reg_ev_superseded_by");
        long seenLines = evidenceValue(owner, "special_reg_ev_file_lines");
        assertThat(seenOldStatusFlag)
                .as("fault must observe old ACTIVE batch already updated to SUPERSEDED")
                .isEqualTo(1L);
        assertThat(seenNewBatchId).as("fault must observe the new batch insert").isGreaterThan(0);
        assertThat(seenSupersededBy).as("fault must observe superseded_by pointing at the new batch")
                .isEqualTo(seenNewBatchId);
        assertThat(seenLines).as("fault must observe new file lines before judgment failure")
                .isGreaterThan(0);

        openIndependent();
        try {
            JdbcTemplate indep = independentJdbc();
            TransactionTemplate tx = independentTx();

            Map<String, Object> oldBatch = tx.execute(st -> indep.queryForMap(
                    "SELECT status, superseded_by_batch_id FROM recon_batch WHERE id = ?", originalBatchId));
            assertThat(oldBatch.get("status")).isEqualTo("ACTIVE");
            assertThat(oldBatch.get("superseded_by_batch_id")).isNull();

            Long newBatchCount = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_batch WHERE id = ?", Long.class, seenNewBatchId));
            assertThat(newBatchCount).isZero();

            Long totalBatches = tx.execute(st -> indep.queryForObject(
                    "SELECT COUNT(*) FROM recon_batch WHERE channel = ?", Long.class, channel));
            assertThat(totalBatches).isEqualTo(1L);

            List<Map<String, Object>> judgmentsAfter = tx.execute(st -> indep.queryForList(
                    """
                    SELECT merchant_reference, judgment_type, judgment_version, tracking_status, executed_db_role
                      FROM recon_judgment WHERE batch_id = ? ORDER BY merchant_reference
                    """,
                    originalBatchId));
            assertThat(judgmentsAfter).isEqualTo(judgmentSnap);

            Map<String, Object> caseAfter = tx.execute(st -> indep.queryForMap(
                    "SELECT case_status, maker_id, proposal_judgment_version, proposal_classification, "
                            + "proposal_evidence_ref, proposal_conclusion, version, executed_db_role "
                            + "FROM recon_case WHERE id = ?",
                    caseId));
            assertThat(caseAfter.get("case_status")).isEqualTo("PENDING_APPROVAL");
            Map<String, Object> proposalBefore = proposalSnap.get(0);
            assertThat(caseAfter.get("case_status")).isEqualTo(proposalBefore.get("case_status"));
            assertThat(caseAfter.get("maker_id")).isEqualTo(proposalBefore.get("maker_id"));
            assertThat(caseAfter.get("proposal_judgment_version"))
                    .isEqualTo(proposalBefore.get("proposal_judgment_version"));
            assertThat(caseAfter.get("proposal_classification"))
                    .isEqualTo(proposalBefore.get("proposal_classification"));
            assertThat(caseAfter.get("proposal_evidence_ref"))
                    .isEqualTo(proposalBefore.get("proposal_evidence_ref"));
            assertThat(caseAfter.get("proposal_conclusion"))
                    .isEqualTo(proposalBefore.get("proposal_conclusion"));
            assertThat(caseAfter.get("version")).isEqualTo(proposalBefore.get("version"));
            assertThat(caseAfter.get("executed_db_role")).isEqualTo(RECON_ROLE);
            assertThat(caseAfter.get("executed_db_role")).isEqualTo(proposalBefore.get("executed_db_role"));

            List<Map<String, Object>> histAfter = tx.execute(st -> indep.queryForList(
                    """
                    SELECT action, old_status, new_status, actor_type, actor_id, classification,
                           evidence_ref, conclusion, executed_db_role, case_version
                      FROM recon_case_history WHERE case_id = ? ORDER BY id
                    """,
                    caseId));
            List<Map<String, Object>> histExpected = caseHistSnap.stream().map(h -> {
                Map<String, Object> m = new LinkedHashMap<>();
                for (String k : List.of("action", "old_status", "new_status", "actor_type", "actor_id",
                        "classification", "evidence_ref", "conclusion", "executed_db_role", "case_version")) {
                    m.put(k, h.get(k));
                }
                return m;
            }).toList();
            assertThat(histAfter).isEqualTo(histExpected);
        } finally {
            closeIndependent();
        }

        System.out.println("SPECIAL_REGRESSION_OK supersede_rollback originalBatch=" + originalBatchId
                + " pendingCase=" + caseId + " seenNewBatchId=" + seenNewBatchId
                + " seenOldSuperseded=" + seenOldStatusFlag + " matchedRef=" + matched);
    }

    // ---- helpers ------------------------------------------------------------------------------------

    private LocalDate freshDay(int offset) {
        LocalDate today = env.clock.instant().atOffset(ZoneOffset.UTC).toLocalDate();
        LocalDate day = today.plusDays(5L + offset);
        env.clock.set(day.atTime(10, 0).toInstant(ZoneOffset.UTC));
        return day;
    }

    private Instant afterCutoff(LocalDate d) {
        return d.plusDays(2).atStartOfDay(ZoneOffset.UTC).toInstant().plusSeconds(1);
    }

    private String funded(long wallet, String channel, long amount) {
        Resp r = env.api.topup(CLIENT, "key-" + UUID.randomUUID(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        String ref = r.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        return ref;
    }

    private Resp importFile(String ch, LocalDate d) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", ch);
        body.put("settlementDay", d.toString());
        return env.api.post(CLIENT, null, OPS + "/batches", body);
    }

    private long importNew(String ch, LocalDate d) {
        Resp r = importFile(ch, d);
        assertThat(r.status()).as("import %s", r.raw()).isEqualTo(201);
        return r.body().get("batch").get("batchId").asLong();
    }

    private static Map<String, Object> adjustment(String ref, Long amount, String txnId, boolean omit, int copies) {
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("merchantReference", ref);
        a.put("amount", amount);
        a.put("channelTxnId", txnId);
        a.put("omit", omit);
        a.put("copies", copies);
        return a;
    }

    private static Map<String, Object> extra(String ref, String txnId, long amount, Instant completedAt, int copies) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("merchantReference", ref);
        e.put("channelTxnId", txnId);
        e.put("amount", amount);
        e.put("completedAt", completedAt.toString());
        e.put("copies", copies);
        return e;
    }

    private static Map<String, Object> differences(List<Map<String, Object>> adjustments,
                                                   List<Map<String, Object>> extras) {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("adjustments", adjustments == null ? List.of() : adjustments);
        d.put("extraRecords", extras == null ? List.of() : extras);
        return d;
    }

    private void seedMatchedOrdersAndFile(JdbcTemplate owner, String channel, LocalDate day, long wallet,
                                          Instant completedAt, Instant createdAt, int n, String prefix) {
        List<Object[]> rows = new ArrayList<>();
        List<Map<String, Object>> extras = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            String ref = prefix + "-" + i;
            String txn = "TXN-" + prefix + "-" + i;
            rows.add(new Object[] {
                    CLIENT, "idem-" + ref, wallet, channel, ref, 1000L + i, "USD", "SUCCEEDED", txn,
                    java.sql.Timestamp.from(completedAt), java.sql.Timestamp.from(completedAt), false,
                    java.sql.Timestamp.from(createdAt), java.sql.Timestamp.from(createdAt)
            });
            Map<String, Object> e = new LinkedHashMap<>();
            e.put("merchantReference", ref);
            e.put("channelTxnId", txn);
            e.put("amount", 1000L + i);
            e.put("completedAt", completedAt.toString());
            extras.add(e);
        }
        owner.batchUpdate(
                """
                INSERT INTO topup_order (
                    client_id, idempotency_key, wallet_id, channel, merchant_reference, amount, currency,
                    status, channel_txn_id, channel_completed_at, confirmation_received_at, needs_inquiry,
                    created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                rows);
        env.simApi.generateSettlement(channel, day, Map.of("extraRecords", extras));
        env.simApi.settlementReady(channel, day);
    }

    private Map<String, Object> judgmentRow(long batchId, String ref) {
        return env.db.row(
                "SELECT id, judgment_type, judgment_version, tracking_status, executed_db_role "
                        + "FROM recon_judgment WHERE batch_id = ? AND merchant_reference = ?",
                batchId, ref);
    }

    private Long caseIdOrNull(long batchId, String ref) {
        List<Map<String, Object>> rows = env.db.rows(
                "SELECT c.id FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                        + "WHERE j.batch_id = ? AND j.merchant_reference = ?",
                batchId, ref);
        return rows.isEmpty() ? null : ((Number) rows.get(0).get("id")).longValue();
    }

    private long caseId(long batchId, String ref) {
        Long id = caseIdOrNull(batchId, ref);
        assertThat(id).as("case for %s", ref).isNotNull();
        return id;
    }

    private Map<String, Object> caseRow(long caseId) {
        return env.db.row("SELECT * FROM recon_case WHERE id = ?", caseId);
    }

    private String caseStatus(long caseId) {
        return String.valueOf(caseRow(caseId).get("case_status"));
    }

    private static void assertHistoryMatchesJudgment(
            Map<String, Object> history, Map<String, Object> judgment, String merchantReference) {
        assertThat(history.get("judgment_type"))
                .as("history judgment_type for %s", merchantReference)
                .isEqualTo(judgment.get("judgment_type"));
        assertThat(history.get("judgment_id"))
                .as("history judgment_id for %s", merchantReference)
                .isNotNull();
        assertThat(judgment.get("id")).as("judgment id for %s", merchantReference).isNotNull();
        assertThat(((Number) history.get("judgment_id")).longValue())
                .as("history judgment_id for %s", merchantReference)
                .isEqualTo(((Number) judgment.get("id")).longValue());
    }

    private List<Map<String, Object>> caseHistory(long caseId) {
        return env.db.rows(
                """
                SELECT action, old_status, new_status, actor_type, actor_id, reason, classification,
                       evidence_ref, conclusion, judgment_id, judgment_type, judgment_version, case_version,
                       maker_id, checker_id, approved_judgment_version, executed_db_role, occurred_at
                  FROM recon_case_history WHERE case_id = ? ORDER BY id
                """,
                caseId);
    }

    private long claim(String operator, long caseId, long version) {
        return actOk(operator, caseId, "claim", Map.of("expectedVersion", version), "CLAIMED");
    }

    private long propose(String operator, long caseId, long version, String classification, String evidence,
                         String conclusion) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("expectedVersion", version);
        body.put("classificationCode", classification);
        body.put("evidenceReference", evidence);
        body.put("conclusion", conclusion);
        return actOk(operator, caseId, "proposals", body, "PENDING_APPROVAL");
    }

    private long actOk(String operator, long caseId, String action, Map<String, Object> body,
                       String expectedStatus) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Operator-Id", operator);
        headers.put("Authorization", io.topupledger.drills.support.DrillConfig.opsBearer(operator));
        Resp r = env.api.http().send("POST", CASES + "/" + caseId + "/" + action, headers, body);
        assertThat(r.status()).as("%s %s", action, r.raw()).isEqualTo(200);
        assertThat(r.body().get("caseStatus").asText()).isEqualTo(expectedStatus);
        return r.body().get("version").asLong();
    }

    private static void prepareEvidenceSequences(JdbcTemplate owner) {
        for (String name : List.of(
                "special_reg_ev_batch_id",
                "special_reg_ev_file_lines",
                "special_reg_ev_judgments",
                "special_reg_ev_old_superseded",
                "special_reg_ev_superseded_by")) {
            owner.execute("DROP SEQUENCE IF EXISTS " + name);
            owner.execute("CREATE SEQUENCE " + name + " MINVALUE 0 START WITH 0");
            owner.execute("SELECT setval('" + name + "', 0, true)");
        }
    }

    private static long evidenceValue(JdbcTemplate owner, String sequence) {
        Long v = owner.queryForObject("SELECT last_value FROM " + sequence, Long.class);
        return v == null ? 0L : v;
    }

    /**
     * BEFORE INSERT trigger on recon_judgment: after {@code afterCount} rows exist for the channel's
     * in-flight import, record uncommitted write evidence into rollback-surviving sequences, then fail.
     */
    private static void installFailTrigger(JdbcTemplate owner, String likePattern, int afterCount,
                                           String channel, LocalDate day) {
        owner.execute(
                """
                CREATE OR REPLACE FUNCTION special_reg_fail_judgment_insert() RETURNS trigger AS $$
                DECLARE
                  jcount bigint;
                  batch_id_seen bigint;
                  lines_seen bigint;
                  old_status text;
                  old_superseded_by bigint;
                BEGIN
                  SELECT COUNT(*) INTO jcount FROM recon_judgment
                   WHERE merchant_reference LIKE '%s';
                  IF jcount >= %d THEN
                    SELECT id INTO batch_id_seen FROM recon_batch
                     WHERE channel = '%s' AND settlement_day = DATE '%s' AND status = 'ACTIVE'
                     ORDER BY id DESC LIMIT 1;
                    SELECT COUNT(*) INTO lines_seen FROM recon_file_line
                     WHERE batch_id = batch_id_seen;
                    SELECT status, superseded_by_batch_id INTO old_status, old_superseded_by
                      FROM recon_batch
                     WHERE channel = '%s' AND settlement_day = DATE '%s' AND status = 'SUPERSEDED'
                     ORDER BY id DESC LIMIT 1;
                    PERFORM setval('special_reg_ev_batch_id', COALESCE(batch_id_seen, 0), true);
                    PERFORM setval('special_reg_ev_file_lines', COALESCE(lines_seen, 0), true);
                    PERFORM setval('special_reg_ev_judgments', jcount, true);
                    PERFORM setval('special_reg_ev_old_superseded',
                                   CASE WHEN old_status = 'SUPERSEDED' THEN 1 ELSE 0 END, true);
                    PERFORM setval('special_reg_ev_superseded_by', COALESCE(old_superseded_by, 0), true);
                    RAISE EXCEPTION 'SPECIAL_REG_INJECTED_FAILURE' USING ERRCODE = 'check_violation';
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = public;
                """.formatted(likePattern, afterCount, channel, day, channel, day));
        owner.execute(
                "CREATE TRIGGER special_reg_fail_judgment BEFORE INSERT ON recon_judgment "
                        + "FOR EACH ROW EXECUTE FUNCTION special_reg_fail_judgment_insert()");
    }

    private static void installFailTriggerAfterCount(JdbcTemplate owner, int afterCount, String channel,
                                                     LocalDate day) {
        owner.execute(
                """
                CREATE OR REPLACE FUNCTION special_reg_fail_judgment_insert() RETURNS trigger AS $$
                DECLARE
                  jcount bigint;
                  batch_id_seen bigint;
                  lines_seen bigint;
                  old_status text;
                  old_superseded_by bigint;
                BEGIN
                  SELECT COUNT(*) INTO jcount FROM recon_judgment j
                    JOIN recon_batch b ON b.id = j.batch_id
                   WHERE b.channel = '%s' AND b.settlement_day = DATE '%s' AND b.status = 'ACTIVE';
                  IF jcount >= %d THEN
                    SELECT id INTO batch_id_seen FROM recon_batch
                     WHERE channel = '%s' AND settlement_day = DATE '%s' AND status = 'ACTIVE'
                     ORDER BY id DESC LIMIT 1;
                    SELECT COUNT(*) INTO lines_seen FROM recon_file_line WHERE batch_id = batch_id_seen;
                    SELECT status, superseded_by_batch_id INTO old_status, old_superseded_by
                      FROM recon_batch
                     WHERE channel = '%s' AND settlement_day = DATE '%s' AND status = 'SUPERSEDED'
                     ORDER BY id DESC LIMIT 1;
                    PERFORM setval('special_reg_ev_batch_id', COALESCE(batch_id_seen, 0), true);
                    PERFORM setval('special_reg_ev_file_lines', COALESCE(lines_seen, 0), true);
                    PERFORM setval('special_reg_ev_judgments', jcount, true);
                    PERFORM setval('special_reg_ev_old_superseded',
                                   CASE WHEN old_status = 'SUPERSEDED' THEN 1 ELSE 0 END, true);
                    PERFORM setval('special_reg_ev_superseded_by', COALESCE(old_superseded_by, 0), true);
                    RAISE EXCEPTION 'SPECIAL_REG_INJECTED_FAILURE' USING ERRCODE = 'check_violation';
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = public;
                """.formatted(channel, day, afterCount, channel, day, channel, day));
        owner.execute(
                "CREATE TRIGGER special_reg_fail_judgment BEFORE INSERT ON recon_judgment "
                        + "FOR EACH ROW EXECUTE FUNCTION special_reg_fail_judgment_insert()");
    }

    private static void dropFailTrigger(JdbcTemplate owner) {
        owner.execute("DROP TRIGGER IF EXISTS special_reg_fail_judgment ON recon_judgment");
        owner.execute("DROP FUNCTION IF EXISTS special_reg_fail_judgment_insert()");
    }

    private DriverManagerDataSource independentDs;
    private JdbcTemplate independentJdbc;
    private TransactionTemplate independentTx;

    private void openIndependent() {
        independentDs = new DriverManagerDataSource(
                DrillConfig.jdbcUrl(env.db.database()), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD);
        independentJdbc = new JdbcTemplate(independentDs);
        independentTx = new TransactionTemplate(new DataSourceTransactionManager(independentDs));
    }

    private void closeIndependent() {
        independentDs = null;
        independentJdbc = null;
        independentTx = null;
    }

    private JdbcTemplate independentJdbc() {
        return independentJdbc;
    }

    private TransactionTemplate independentTx() {
        return independentTx;
    }
}
