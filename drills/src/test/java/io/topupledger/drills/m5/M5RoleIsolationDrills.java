package io.topupledger.drills.m5;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.Http.Resp;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The four hard checks of the role separation: what each runtime role cannot do (asked of PostgreSQL
 * directly, as that role), and which role really wrote the rows behind the HTTP endpoints.
 */
@Tag("m5")
class M5RoleIsolationDrills extends M5Base {

    private static final String DENIED = "SQLSTATE 42501";

    @Test
    @Drill(milestone = "m5", scenario = "m5-01-recon-role-cannot-touch-the-ledger",
            title = "ledger_recon_app, connected directly, cannot insert, update or delete an entry, change a "
                    + "balance or tamper with an order: every statement fails with SQLSTATE 42501",
            injectionPoint = "direct SQL as ledger_recon_app")
    void reconRoleCannotTouchTheLedger() {
        long wallet = env.api.createWallet(CLIENT);
        FundedTopup t = fund(wallet, 9_000);
        Map<String, Object> before = ledgerContent();
        long entryId = ((Number) env.db.row("SELECT MIN(id) AS id FROM ledger_entry WHERE business_id = ?", t.ref())
                .get("id")).longValue();

        report.step("Connect to PostgreSQL as " + RECON_ROLE + " and confirm who we are and that reading works");
        assertThat(env.db.recon().queryForObject("SELECT current_user", String.class)).isEqualTo(RECON_ROLE);
        assertThat(env.db.recon().queryForObject("SELECT COUNT(*) FROM ledger_entry", Long.class)).isPositive();
        assertThat(env.db.recon().queryForObject("SELECT balance FROM wallet WHERE account_id = ?", Long.class, wallet))
                .isEqualTo(9_000);

        report.step("Try to change the ledger as " + RECON_ROLE);
        Map<String, String> attempts = new LinkedHashMap<>();
        attempts.put("INSERT ledger_entry", sqlError(env.db.recon(),
                "INSERT INTO ledger_entry (transaction_id, line_no, account_id, direction, amount, currency, "
                        + "business_id, created_at) SELECT transaction_id, 3, account_id, direction, amount, "
                        + "currency, business_id, now() FROM ledger_entry WHERE id = ?", entryId));
        attempts.put("UPDATE ledger_entry", sqlError(env.db.recon(),
                "UPDATE ledger_entry SET amount = amount + 1 WHERE id = ?", entryId));
        attempts.put("DELETE ledger_entry", sqlError(env.db.recon(), "DELETE FROM ledger_entry WHERE id = ?", entryId));
        attempts.put("TRUNCATE ledger_entry", sqlError(env.db.recon(), "TRUNCATE ledger_entry"));
        attempts.put("UPDATE wallet.balance", sqlError(env.db.recon(),
                "UPDATE wallet SET balance = balance + 100 WHERE account_id = ?", wallet));
        attempts.put("INSERT wallet", sqlError(env.db.recon(), "INSERT INTO wallet DEFAULT VALUES"));
        attempts.put("DELETE wallet", sqlError(env.db.recon(), "DELETE FROM wallet WHERE account_id = ?", wallet));
        attempts.put("INSERT ledger_transaction", sqlError(env.db.recon(),
                "INSERT INTO ledger_transaction DEFAULT VALUES"));
        attempts.put("UPDATE topup_order", sqlError(env.db.recon(),
                "UPDATE topup_order SET amount = amount + 1 WHERE merchant_reference = ?", t.ref()));
        attempts.put("DELETE topup_order", sqlError(env.db.recon(),
                "DELETE FROM topup_order WHERE merchant_reference = ?", t.ref()));
        attempts.put("INSERT topup_order", sqlError(env.db.recon(), "INSERT INTO topup_order DEFAULT VALUES"));
        attempts.put("UPDATE reversal_order", sqlError(env.db.recon(), "UPDATE reversal_order SET status = 'SUCCEEDED'"));
        attempts.put("INSERT reversal_order", sqlError(env.db.recon(),
                "INSERT INTO reversal_order DEFAULT VALUES"));
        attempts.put("INSERT transfer_order", sqlError(env.db.recon(),
                "INSERT INTO transfer_order DEFAULT VALUES"));
        attempts.put("UPDATE transfer_order", sqlError(env.db.recon(), "UPDATE transfer_order SET amount = amount + 1"));
        attempts.put("UPDATE outbox_event", sqlError(env.db.recon(), "UPDATE outbox_event SET status = 'SENT'"));
        attempts.put("INSERT outbox_event", sqlError(env.db.recon(), "INSERT INTO outbox_event DEFAULT VALUES"));
        attempts.put("DELETE outbox_event", sqlError(env.db.recon(), "DELETE FROM outbox_event"));
        attempts.put("INSERT wallet_activity", sqlError(env.db.recon(),
                "INSERT INTO wallet_activity DEFAULT VALUES"));
        attempts.put("ALTER TABLE ledger_entry DISABLE TRIGGER", sqlError(env.db.recon(),
                "ALTER TABLE ledger_entry DISABLE TRIGGER ledger_entry_no_update_delete"));
        report.observe("statements rejected for " + RECON_ROLE + " (verbatim)", attempts);
        assertThat(attempts).allSatisfy((what, error) -> assertThat(error).as(what).startsWith(DENIED));

        report.step("The catalog agrees: on every ledger table the role holds SELECT and nothing else");
        List<Map<String, Object>> grants = report.query(RECON_ROLE + " privileges on ledger tables",
                "SELECT table_name, string_agg(privilege_type, ',' ORDER BY privilege_type) AS privileges "
                        + "FROM information_schema.role_table_grants WHERE grantee = ? AND table_name IN ("
                        + "'account', 'wallet', 'ledger_transaction', 'ledger_entry', 'topup_order', 'reversal_order', "
                        + "'transfer_order', 'outbox_event', 'exception_record', 'consumed_event', 'wallet_activity') "
                        + "GROUP BY table_name ORDER BY table_name", RECON_ROLE);
        assertThat(grants).hasSize(11).allSatisfy(g -> assertThat(g.get("privileges")).isEqualTo("SELECT"));
        assertThat(report.query(RECON_ROLE + " privileges on idempotency_record",
                "SELECT privilege_type FROM information_schema.role_table_grants WHERE grantee = ? "
                        + "AND table_name = 'idempotency_record'", RECON_ROLE)).isEmpty();

        report.step("Entries, balances and orders are byte-for-byte what they were");
        assertThat(ledgerContent()).isEqualTo(before);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(9_000);
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-02-app-role-cannot-write-reconciliation-or-cases",
            title = "ledger_app, connected directly, cannot write a reconciliation batch, a judgment, a case or "
                    + "the case history: every statement fails with SQLSTATE 42501",
            injectionPoint = "direct SQL as ledger_app")
    void appRoleCannotWriteReconciliation() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 1_200);
        channelSucceeds(ref);
        env.simApi.generateSettlement(channel, day, null);
        long batch = importNew(channel, day);
        long caseId = caseId(batch, ref);
        ok(claim(OP_A, caseId, 1), "CLAIMED");
        Map<String, Object> caseBefore = caseRow(caseId);
        Map<String, Object> countsBefore = reconCounts();
        long historyBefore = counts("recon_case_history");

        report.step("Connect as " + APP_ROLE + " and try to write every reconciliation and case table");
        assertThat(env.db.app().queryForObject("SELECT current_user", String.class)).isEqualTo(APP_ROLE);
        Map<String, String> attempts = new LinkedHashMap<>();
        attempts.put("INSERT recon_batch", sqlError(env.db.app(),
                "INSERT INTO recon_batch (channel, settlement_day, file_hash, status, file_content, imported_at) "
                        + "VALUES ('X', current_date, 'h', 'ACTIVE', '', now())"));
        attempts.put("UPDATE recon_batch", sqlError(env.db.app(),
                "UPDATE recon_batch SET last_judged_at = now() WHERE id = ?", batch));
        attempts.put("DELETE recon_batch", sqlError(env.db.app(), "DELETE FROM recon_batch WHERE id = ?", batch));
        attempts.put("INSERT recon_file_line", sqlError(env.db.app(),
                "INSERT INTO recon_file_line (batch_id, line_no, merchant_reference, channel_txn_id, amount, currency, "
                        + "completed_at, raw) VALUES (?, 999, 'x', 'x', 1, 'USD', now(), 'x')", batch));
        attempts.put("INSERT recon_judgment", sqlError(env.db.app(),
                "INSERT INTO recon_judgment (batch_id, channel, merchant_reference, judgment_type, direction, detail, "
                        + "tracking_status, created_at, updated_at) VALUES (?, 'X', 'x', 'MATCHED', 'BOTH', '{}', "
                        + "'CLOSED', now(), now())", batch));
        attempts.put("UPDATE recon_judgment", sqlError(env.db.app(),
                "UPDATE recon_judgment SET judgment_type = 'MATCHED' WHERE batch_id = ?", batch));
        attempts.put("DELETE recon_judgment", sqlError(env.db.app(), "DELETE FROM recon_judgment WHERE batch_id = ?", batch));
        attempts.put("INSERT recon_judgment_history", sqlError(env.db.app(),
                "INSERT INTO recon_judgment_history (judgment_id, old_type, new_type, old_direction, new_direction, "
                        + "old_notes, new_notes, reason, changed_at, new_version) "
                        + "SELECT id, 'A', 'B', 'BOTH', 'BOTH', '', '', 'x', now(), 2 FROM recon_judgment LIMIT 1"));
        attempts.put("UPDATE recon_judgment_history", sqlError(env.db.app(), "UPDATE recon_judgment_history SET reason = 'x'"));
        attempts.put("DELETE recon_judgment_history", sqlError(env.db.app(), "DELETE FROM recon_judgment_history"));
        attempts.put("INSERT settlement_ready", sqlError(env.db.app(),
                "INSERT INTO settlement_ready (channel, settlement_day, received_at) VALUES ('X', current_date, now())"));
        attempts.put("INSERT recon_case", sqlError(env.db.app(),
                "INSERT INTO recon_case (judgment_id, case_status, opened_at, updated_at) "
                        + "VALUES (1, 'OPEN', now(), now())"));
        attempts.put("UPDATE recon_case (close it directly)", sqlError(env.db.app(),
                "UPDATE recon_case SET case_status = 'RESOLVED_CLOSED' WHERE id = ?", caseId));
        attempts.put("DELETE recon_case", sqlError(env.db.app(), "DELETE FROM recon_case WHERE id = ?", caseId));
        attempts.put("INSERT recon_case_history", sqlError(env.db.app(),
                "INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, actor_type, "
                        + "actor_id, judgment_type, judgment_version, case_version, occurred_at) "
                        + "SELECT id, judgment_id, 'NOTE_ADDED', 'CLAIMED', 'CLAIMED', 'OPERATOR', 'x', 'MATCHED', 1, 2, "
                        + "now() FROM recon_case LIMIT 1"));
        attempts.put("UPDATE recon_case_history", sqlError(env.db.app(), "UPDATE recon_case_history SET actor_id = 'x'"));
        attempts.put("DELETE recon_case_history", sqlError(env.db.app(), "DELETE FROM recon_case_history"));
        report.observe("statements rejected for " + APP_ROLE + " (verbatim)", attempts);
        assertThat(attempts).allSatisfy((what, error) -> assertThat(error).as(what).startsWith(DENIED));

        report.step("The catalog agrees: the transaction role holds no privilege at all on these tables");
        assertThat(report.query(APP_ROLE + " privileges on reconciliation and case tables",
                "SELECT table_name, privilege_type FROM information_schema.role_table_grants WHERE grantee = ? "
                        + "AND table_name IN ('settlement_ready', 'recon_batch', 'recon_file_line', 'recon_judgment', "
                        + "'recon_judgment_history', 'recon_case', 'recon_case_history')", APP_ROLE)).isEmpty();
        report.query(RECON_ROLE + " privileges on reconciliation and case tables",
                "SELECT table_name, string_agg(privilege_type, ',' ORDER BY privilege_type) AS privileges "
                        + "FROM information_schema.role_table_grants WHERE grantee = ? AND table_name LIKE 'recon_%' "
                        + "GROUP BY table_name ORDER BY table_name", RECON_ROLE);

        report.step("Nothing was written");
        assertThat(caseRow(caseId)).isEqualTo(caseBefore);
        assertThat(reconCounts()).isEqualTo(countsBefore);
        assertThat(counts("recon_case_history")).isEqualTo(historyBefore);
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-03-m4-import-and-rejudge-run-as-recon-role",
            title = "The M4 import and the M4 rejudge, called over real HTTP, are written by ledger_recon_app: "
                    + "the trigger-stamped current_user of their rows says so",
            injectionPoint = "none (real HTTP import and rejudge, evidence read from the trigger-stamped column)")
    void importAndRejudgeRunAsReconRole() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 2_500);
        channelSucceeds(ref); // callback withheld
        String matched = fund0(wallet, 700);
        env.simApi.generateSettlement(channel, day, null);

        report.step("POST /api/ops/reconciliation/batches (import) over HTTP");
        long batch = importNew(channel, day);
        List<Map<String, Object>> afterImport = report.query("rows written by the import transaction",
                """
                SELECT 'recon_batch' AS tbl, id, executed_db_role FROM recon_batch WHERE id = ?
                UNION ALL SELECT 'recon_judgment', id, executed_db_role FROM recon_judgment WHERE batch_id = ?
                UNION ALL SELECT 'recon_case', c.id, c.executed_db_role FROM recon_case c
                            JOIN recon_judgment j ON j.id = c.judgment_id WHERE j.batch_id = ?
                UNION ALL SELECT 'recon_case_history', h.id, h.executed_db_role FROM recon_case_history h
                            JOIN recon_judgment j ON j.id = h.judgment_id WHERE j.batch_id = ?
                ORDER BY 1, 2
                """, batch, batch, batch, batch);
        assertThat(afterImport).extracting(r -> r.get("tbl")).contains("recon_batch", "recon_judgment", "recon_case",
                "recon_case_history");
        assertThat(afterImport).allSatisfy(r -> assertThat(r.get("executed_db_role")).isEqualTo(RECON_ROLE));
        assertThat(typeOf(batch, ref)).isEqualTo("CHANNEL_SUCCESS_INTERNAL_NOT_POSTED");
        assertThat(typeOf(batch, matched)).isEqualTo("MATCHED");
        assertThat(env.db.count("SELECT COUNT(*) FROM recon_judgment_history h JOIN recon_judgment j "
                + "ON j.id = h.judgment_id WHERE j.batch_id = ?", batch)).as("no judgment history before the rejudge")
                .isZero();

        report.step("The ledger posts through its own path (late callback), then POST .../rejudge over HTTP");
        deliverCallback(ref);
        Resp r = rejudge(batch);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().get("changed").asInt()).isEqualTo(1);
        List<Map<String, Object>> afterRejudge = report.query("rows written by the rejudge transaction",
                """
                SELECT 'recon_judgment_history' AS tbl, h.id, h.old_type, h.new_type, h.new_version, h.executed_db_role
                  FROM recon_judgment_history h JOIN recon_judgment j ON j.id = h.judgment_id WHERE j.batch_id = ?
                UNION ALL
                SELECT 'recon_judgment', j.id, NULL, j.judgment_type, j.judgment_version, j.executed_db_role
                  FROM recon_judgment j WHERE j.batch_id = ? AND j.merchant_reference = ?
                UNION ALL
                SELECT 'recon_batch', b.id, NULL, NULL, NULL, b.executed_db_role FROM recon_batch b WHERE b.id = ?
                ORDER BY 1, 2
                """, batch, batch, ref, batch);
        assertThat(afterRejudge).hasSize(3)
                .allSatisfy(row -> assertThat(row.get("executed_db_role")).isEqualTo(RECON_ROLE));
        assertThat(afterRejudge.get(2)).containsEntry("tbl", "recon_judgment_history")
                .containsEntry("old_type", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED").containsEntry("new_type", "MATCHED")
                .containsEntry("new_version", 2L);

        report.step("The stamp cannot be chosen by the writer: the same INSERT sent directly with a made-up role "
                + "value comes back with the session's real role (transactions rolled back)");
        long judgmentId = ((Number) judgmentRow(batch, ref).get("id")).longValue();
        String forgedInsert = "INSERT INTO recon_judgment_history (judgment_id, old_type, new_type, old_direction, "
                + "new_direction, old_notes, new_notes, reason, changed_at, new_version, executed_db_role) "
                + "VALUES (?, 'A', 'B', 'BOTH', 'BOTH', '', '', 'forged', now(), 3, 'ledger_app') "
                + "RETURNING executed_db_role";
        Map<String, Object> forged = new LinkedHashMap<>();
        forged.put("judgment history insert as " + RECON_ROLE + " claiming 'ledger_app'",
                returningThenRollback(env.db.recon(), forgedInsert, judgmentId));
        forged.put("batch update as " + RECON_ROLE + " claiming 'ledger_app'", returningThenRollback(env.db.recon(),
                "UPDATE recon_batch SET executed_db_role = 'ledger_app' WHERE id = ? RETURNING executed_db_role",
                batch));
        forged.put("judgment history insert as table owner claiming 'ledger_app'",
                returningThenRollback(env.db.owner(), forgedInsert, judgmentId));
        report.observe("stamp returned by PostgreSQL for forged role values", forged);
        assertThat(forged.get("judgment history insert as " + RECON_ROLE + " claiming 'ledger_app'"))
                .isEqualTo(RECON_ROLE);
        assertThat(forged.get("batch update as " + RECON_ROLE + " claiming 'ledger_app'")).isEqualTo(RECON_ROLE);
        assertThat(forged.get("judgment history insert as table owner claiming 'ledger_app'"))
                .isEqualTo("ledger_migrator");

        report.step("The application holds two separate pools: the transaction pool is " + APP_ROLE
                + ", the reconciliation pool is " + RECON_ROLE);
        Map<String, Object> pools = new LinkedHashMap<>();
        pools.put("primary JdbcTemplate current_user", env.bean(org.springframework.jdbc.core.JdbcTemplate.class)
                .queryForObject("SELECT current_user", String.class));
        pools.put("reconJdbcTemplate current_user", env.bean("reconJdbcTemplate",
                org.springframework.jdbc.core.JdbcTemplate.class).queryForObject("SELECT current_user", String.class));
        report.observe("connection pools of the running application", pools);
        assertThat(pools).containsEntry("primary JdbcTemplate current_user", APP_ROLE)
                .containsEntry("reconJdbcTemplate current_user", RECON_ROLE);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(3_200);
    }

    private String fund0(long wallet, long amount) {
        String ref = pendingOrder(wallet, amount);
        channelSucceeds(ref);
        deliverCallback(ref);
        return ref;
    }

    @Test
    @Drill(milestone = "m5", scenario = "m5-04-case-actions-run-as-recon-role-history-append-only",
            title = "Claim, note, proposal, reject, approve and reopen over real HTTP are written by "
                    + "ledger_recon_app; a forged role value is overwritten by the trigger; the case history "
                    + "accepts no UPDATE, DELETE or TRUNCATE from anyone",
            injectionPoint = "real HTTP case actions; direct SQL with a forged executed_db_role")
    void caseActionsRunAsReconRole() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = fund0(wallet, 4_000);
        env.simApi.generateSettlement(channel, day,
                differences(List.of(adjustment(ref, 4_050L, null, false, 1)), null));
        long batch = importNew(channel, day);
        assertThat(typeOf(batch, ref)).isEqualTo("AMOUNT_MISMATCH");
        long caseId = caseId(batch, ref);

        report.step("Operators act over HTTP: claim, note, proposal, reject, proposal, approve, reopen");
        long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
        v = ok(note(OP_A, caseId, v, "asked the channel for its record"), "INVESTIGATING");
        v = ok(propose(OP_A, caseId, v, "CHANNEL_FEE_DIFFERENCE", "EXT-TICKET-1001", "channel booked a fee of 50"),
                "PENDING_APPROVAL");
        v = ok(reject(OP_B, caseId, v, "ticket number does not show the fee"), "INVESTIGATING");
        v = ok(propose(OP_A, caseId, v, "CHANNEL_FEE_DIFFERENCE", "EXT-TICKET-1002", "fee confirmed by the channel"),
                "PENDING_APPROVAL");
        v = ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");
        v = ok(reopen(OP_B, caseId, v, "closed on the wrong ticket"), "REOPENED");

        List<Map<String, Object>> history = caseHistory(caseId);
        assertThat(history).extracting(h -> h.get("action")).containsExactly("OPENED", "CLAIMED", "NOTE_ADDED",
                "PROPOSAL_SUBMITTED", "REJECTED", "PROPOSAL_SUBMITTED", "APPROVED", "REOPENED");
        assertThat(history).allSatisfy(h -> assertThat(h.get("executed_db_role")).isEqualTo(RECON_ROLE));
        assertThat(caseRow(caseId)).containsEntry("executed_db_role", RECON_ROLE);

        report.step("Forged role values sent directly to PostgreSQL are overwritten with the real current_user "
                + "(transactions rolled back so the drill leaves no row behind)");
        String forgedInsert = "INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, "
                + "actor_type, actor_id, judgment_type, judgment_version, case_version, occurred_at, executed_db_role) "
                + "SELECT id, judgment_id, 'NOTE_ADDED', case_status, case_status, 'OPERATOR', 'forger', "
                + "'AMOUNT_MISMATCH', 1, version + 1, now(), ? FROM recon_case WHERE id = ? RETURNING executed_db_role";
        Map<String, Object> forged = new LinkedHashMap<>();
        forged.put("history insert as " + RECON_ROLE + " claiming 'ledger_app'",
                returningThenRollback(env.db.recon(), forgedInsert, "ledger_app", caseId));
        forged.put("history insert as " + RECON_ROLE + " claiming 'postgres'",
                returningThenRollback(env.db.recon(), forgedInsert, "postgres", caseId));
        forged.put("history insert as table owner claiming '" + RECON_ROLE + "'",
                returningThenRollback(env.db.owner(), forgedInsert, RECON_ROLE, caseId));
        forged.put("case update as " + RECON_ROLE + " claiming 'ledger_app'", returningThenRollback(env.db.recon(),
                "UPDATE recon_case SET executed_db_role = 'ledger_app' WHERE id = ? RETURNING executed_db_role",
                caseId));
        report.observe("stamp returned by PostgreSQL for forged role values", forged);
        assertThat(forged.get("history insert as " + RECON_ROLE + " claiming 'ledger_app'")).isEqualTo(RECON_ROLE);
        assertThat(forged.get("history insert as " + RECON_ROLE + " claiming 'postgres'")).isEqualTo(RECON_ROLE);
        assertThat(forged.get("history insert as table owner claiming '" + RECON_ROLE + "'"))
                .isEqualTo("ledger_migrator");
        assertThat(forged.get("case update as " + RECON_ROLE + " claiming 'ledger_app'")).isEqualTo(RECON_ROLE);
        assertThat(report.query("no column default could stand in for the trigger",
                "SELECT table_name, column_default FROM information_schema.columns "
                        + "WHERE column_name = 'executed_db_role' ORDER BY table_name"))
                // V5 stamped 5 recon tables; V7 adds topup_manual_resolution(+_history) with the same stamp.
                .hasSize(7).allSatisfy(c -> assertThat(c.get("column_default")).isNull());

        report.step("The history is append-only: " + RECON_ROLE + " has no UPDATE/DELETE privilege, and the "
                + "triggers stop the table owner as well");
        Map<String, String> attempts = new LinkedHashMap<>();
        attempts.put(RECON_ROLE + " UPDATE recon_case_history", sqlError(env.db.recon(),
                "UPDATE recon_case_history SET actor_id = 'someone-else' WHERE case_id = ?", caseId));
        attempts.put(RECON_ROLE + " DELETE recon_case_history", sqlError(env.db.recon(),
                "DELETE FROM recon_case_history WHERE case_id = ?", caseId));
        attempts.put(RECON_ROLE + " TRUNCATE recon_case_history", sqlError(env.db.recon(), "TRUNCATE recon_case_history"));
        attempts.put(RECON_ROLE + " DELETE recon_case", sqlError(env.db.recon(), "DELETE FROM recon_case WHERE id = ?", caseId));
        attempts.put("owner UPDATE recon_case_history", sqlError(env.db.owner(),
                "UPDATE recon_case_history SET actor_id = 'someone-else' WHERE case_id = ?", caseId));
        attempts.put("owner DELETE recon_case_history", sqlError(env.db.owner(),
                "DELETE FROM recon_case_history WHERE case_id = ?", caseId));
        attempts.put("owner TRUNCATE recon_case_history", sqlError(env.db.owner(), "TRUNCATE recon_case_history"));
        report.observe("rejected statements (verbatim)", attempts);
        assertThat(attempts).allSatisfy((what, error) -> {
            if (what.startsWith(RECON_ROLE)) {
                assertThat(error).as(what).startsWith(DENIED);
            } else {
                assertThat(error).as(what).contains("append-only");
            }
        });
        assertThat(report.query(RECON_ROLE + " privileges on the case history",
                "SELECT privilege_type FROM information_schema.role_table_grants WHERE grantee = ? "
                        + "AND table_name = 'recon_case_history' ORDER BY 1", RECON_ROLE))
                .extracting(row -> row.get("privilege_type")).containsExactly("INSERT", "SELECT");
        assertThat(caseHistory(caseId)).isEqualTo(history);
        assertThat(caseVersion(caseId)).isEqualTo(v);
    }
}
