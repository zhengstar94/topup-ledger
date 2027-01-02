package io.topupledger.drills.m5;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.m4.M4Base;
import io.topupledger.drills.support.Http.Resp;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Shared helpers for the M5 drills: operators acting over real HTTP, and direct SQL as each database role. */
public abstract class M5Base extends M4Base {

    protected static final String CASES = OPS + "/cases";
    protected static final String OP_A = "operator-a";
    protected static final String OP_B = "operator-b";
    protected static final String RECON_ROLE = io.topupledger.drills.support.DrillConfig.RECON_USER;
    protected static final String APP_ROLE = io.topupledger.drills.support.DrillConfig.APP_USER;

    // ---- case API over real HTTP ---------------------------------------------------------------------

    protected Resp act(String operator, long caseId, String action, Map<String, Object> body) {
        Map<String, String> headers = new LinkedHashMap<>();
        if (operator != null) {
            headers.put("X-Operator-Id", operator);
            if (io.topupledger.drills.support.DrillConfig.OPS_TOKENS.containsKey(operator)) {
                headers.put("Authorization", io.topupledger.drills.support.DrillConfig.opsBearer(operator));
            } else {
                headers.put("Authorization", io.topupledger.drills.support.DrillConfig.opsBearer(OP_A));
            }
        }
        return env.api.http().send("POST", CASES + "/" + caseId + "/" + action, headers, body);
    }

    protected static Map<String, Object> body(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    protected Resp claim(String operator, long caseId, long version) {
        return act(operator, caseId, "claim", body("expectedVersion", version));
    }

    protected Resp note(String operator, long caseId, long version, String note) {
        return act(operator, caseId, "notes", body("expectedVersion", version, "note", note));
    }

    protected Resp propose(String operator, long caseId, long version, String classification, String evidence,
                           String conclusion) {
        return act(operator, caseId, "proposals", body("expectedVersion", version, "classificationCode",
                classification, "evidenceReference", evidence, "conclusion", conclusion));
    }

    protected Resp reject(String operator, long caseId, long version, String reason) {
        return act(operator, caseId, "reject", body("expectedVersion", version, "reason", reason));
    }

    protected Resp approve(String operator, long caseId, long version) {
        return act(operator, caseId, "approve", body("expectedVersion", version));
    }

    protected Resp reopen(String operator, long caseId, long version, String reason) {
        return act(operator, caseId, "reopen", body("expectedVersion", version, "reason", reason));
    }

    /** Asserts the answer is 200 with the expected status and returns the new case version. */
    protected long ok(Resp r, String expectedStatus) {
        assertThat(r.status()).as("answer %s", r.raw()).isEqualTo(200);
        assertThat(r.body().get("caseStatus").asText()).isEqualTo(expectedStatus);
        return r.body().get("version").asLong();
    }

    protected void refused(Resp r, int status, String code) {
        assertThat(r.status()).as("answer %s", r.raw()).isEqualTo(status);
        assertThat(r.code()).isEqualTo(code);
    }

    protected Resp getCase(long caseId) {
        return env.api.http().send("GET", CASES + "/" + caseId, Map.of(), null);
    }

    // ---- case rows straight from the database ----------------------------------------------------------

    protected long caseId(long batchId, String ref) {
        return ((Number) env.db.row(
                "SELECT c.id FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                        + "WHERE j.batch_id = ? AND j.merchant_reference = ?", batchId, ref).get("id")).longValue();
    }

    /** The whole case row, every column. */
    protected Map<String, Object> caseRow(long caseId) {
        return env.db.row("SELECT * FROM recon_case WHERE id = ?", caseId);
    }

    protected String caseStatus(long caseId) {
        return (String) caseRow(caseId).get("case_status");
    }

    protected long caseVersion(long caseId) {
        return ((Number) caseRow(caseId).get("version")).longValue();
    }

    protected List<Map<String, Object>> caseHistory(long caseId) {
        return report.query("history of case " + caseId,
                "SELECT action, old_status, new_status, actor_type, actor_id, reason, classification, evidence_ref, "
                        + "conclusion, judgment_type, judgment_version, case_version, maker_id, checker_id, "
                        + "approved_judgment_version, executed_db_role, occurred_at "
                        + "FROM recon_case_history WHERE case_id = ? ORDER BY id", caseId);
    }

    protected List<String> actions(long caseId) {
        return env.db.rows("SELECT action FROM recon_case_history WHERE case_id = ? ORDER BY id", caseId).stream()
                .map(r -> (String) r.get("action")).toList();
    }

    protected Map<String, Object> judgmentRow(long batchId, String ref) {
        return env.db.row("SELECT id, judgment_type, judgment_version, tracking_status, executed_db_role "
                + "FROM recon_judgment WHERE batch_id = ? AND merchant_reference = ?", batchId, ref);
    }

    /** Entries and balances with their full content, not only counts. */
    protected Map<String, Object> ledgerContent() {
        return env.db.row(
                """
                SELECT (SELECT COALESCE(md5(string_agg(e::text, '|' ORDER BY e.id)), '') FROM ledger_entry e) AS entries,
                       (SELECT COALESCE(md5(string_agg(w::text, '|' ORDER BY w.account_id)), '') FROM wallet w) AS wallets,
                       (SELECT COALESCE(md5(string_agg(o::text, '|' ORDER BY o.id)), '') FROM topup_order o) AS orders,
                       (SELECT COUNT(*) FROM ledger_entry) AS entry_count,
                       (SELECT COALESCE(SUM(balance), 0) FROM wallet) AS balance_total
                """);
    }

    // ---- direct SQL as a given database role -----------------------------------------------------------

    /** Runs the statement and returns "SQLSTATE xxxxx: message", or null if the database accepted it. */
    protected static String sqlError(JdbcTemplate jdbc, String sql, Object... args) {
        try {
            jdbc.update(sql, args);
            return null;
        } catch (RuntimeException e) {
            Throwable t = e;
            while (t != null && !(t instanceof SQLException)) {
                t = t.getCause();
            }
            SQLException sql0 = (SQLException) t;
            return sql0 == null ? e.toString() : "SQLSTATE " + sql0.getSQLState() + ": "
                    + sql0.getMessage().lines().findFirst().orElse("");
        }
    }

    /** Runs "INSERT/UPDATE ... RETURNING x" in a transaction that is rolled back, and returns x. */
    protected static String returningThenRollback(JdbcTemplate jdbc, String sql, Object... args) {
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        return tx.execute(st -> {
            String value = jdbc.queryForObject(sql, String.class, args);
            st.setRollbackOnly();
            return value;
        });
    }
}
