package io.topupledger.drills.m1;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

@Tag("m1")
class M1DatabaseGuardDrills extends DrillBase {

    private String sqlError(JdbcTemplate jdbc, String sql, Object... args) {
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

    @Test
    @Drill(milestone = "m1", scenario = "m1-11-app-account-cannot-change-entries",
            title = "The application account cannot UPDATE or DELETE posted entries; database constraints backstop the rest")
    void appAccountCannotChangeEntries() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        Resp r = env.api.topup(CLIENT, key(), wallet, 10_000, channel);
        String ref = r.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        var before = env.db.rows("SELECT id, account_id, direction, amount FROM ledger_entry WHERE business_id = ? "
                + "ORDER BY id", ref);
        assertThat(before).hasSize(2);
        long entryId = (Long) before.get(0).get("id");
        long txId = env.db.count("SELECT id FROM ledger_transaction WHERE business_id = ?", ref);

        Map<String, String> attempts = new LinkedHashMap<>();

        report.step("As the application account (ledger_app): UPDATE, DELETE, TRUNCATE on ledger_entry");
        attempts.put("app UPDATE ledger_entry",
                sqlError(env.db.app(), "UPDATE ledger_entry SET amount = amount + 1 WHERE id = ?", entryId));
        attempts.put("app DELETE ledger_entry",
                sqlError(env.db.app(), "DELETE FROM ledger_entry WHERE id = ?", entryId));
        attempts.put("app TRUNCATE ledger_entry", sqlError(env.db.app(), "TRUNCATE ledger_entry"));
        attempts.put("app DROP TRIGGER", sqlError(env.db.app(),
                "DROP TRIGGER ledger_entry_no_update_delete ON ledger_entry"));
        attempts.put("app ALTER TABLE DISABLE TRIGGER", sqlError(env.db.app(),
                "ALTER TABLE ledger_entry DISABLE TRIGGER ledger_entry_no_update_delete"));
        assertThat(attempts.get("app UPDATE ledger_entry")).contains("42501");
        assertThat(attempts.get("app DELETE ledger_entry")).contains("42501");
        assertThat(attempts.get("app TRUNCATE ledger_entry")).contains("42501");
        assertThat(attempts.get("app DROP TRIGGER")).contains("42501");
        assertThat(attempts.get("app ALTER TABLE DISABLE TRIGGER")).contains("42501");

        report.step("The trigger is a second line: even the table owner's UPDATE / DELETE is rejected by it");
        attempts.put("owner UPDATE ledger_entry",
                sqlError(env.db.owner(), "UPDATE ledger_entry SET amount = amount + 1 WHERE id = ?", entryId));
        attempts.put("owner DELETE ledger_entry",
                sqlError(env.db.owner(), "DELETE FROM ledger_entry WHERE id = ?", entryId));
        assertThat(attempts.get("owner UPDATE ledger_entry")).contains("append-only");
        assertThat(attempts.get("owner DELETE ledger_entry")).contains("append-only");

        report.step("As the application account: other constraint backstops");
        attempts.put("app posts the same business operation twice", sqlError(env.db.app(),
                "INSERT INTO ledger_transaction (type, business_id, created_at) VALUES ('TOPUP', ?, now())", ref));
        attempts.put("app inserts a one-sided (unbalanced) entry", sqlError(env.db.app(),
                "INSERT INTO ledger_entry (transaction_id, line_no, account_id, direction, amount, currency, "
                        + "business_id, created_at) VALUES (?, 3, ?, 'CREDIT', 5, 'USD', ?, now())",
                txId, wallet, ref));
        attempts.put("app drives a wallet balance negative", sqlError(env.db.app(),
                "UPDATE wallet SET balance = -1 WHERE account_id = ?", wallet));
        attempts.put("app moves a terminal order back to PENDING", sqlError(env.db.app(),
                "UPDATE topup_order SET status = 'PENDING', confirmation_received_at = NULL "
                        + "WHERE merchant_reference = ?", ref));
        attempts.put("app reuses an idempotency key row", sqlError(env.db.app(),
                "INSERT INTO idempotency_record (client_id, idempotency_key, operation, request_hash, status, "
                        + "lease_token, lease_expires_at, created_at) "
                        + "SELECT client_id, idempotency_key, 'TOPUP', 'x', 'PROCESSING', gen_random_uuid(), now(), now() "
                        + "FROM idempotency_record LIMIT 1"));
        assertThat(attempts.get("app posts the same business operation twice")).contains("23505");
        assertThat(attempts.get("app inserts a one-sided (unbalanced) entry")).contains("unbalanced");
        assertThat(attempts.get("app drives a wallet balance negative")).contains("23514");
        assertThat(attempts.get("app moves a terminal order back to PENDING")).contains("terminal");
        assertThat(attempts.get("app reuses an idempotency key row")).contains("23505");
        report.observe("rejected statements", attempts);

        report.step("Ownership and privileges as recorded in the catalog");
        assertThat(report.query("table owners",
                "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"))
                .allSatisfy(row -> assertThat(row.get("tableowner")).isEqualTo("ledger_migrator"));
        assertThat(report.query("ledger_app privileges on ledger_entry",
                "SELECT privilege_type FROM information_schema.role_table_grants "
                        + "WHERE grantee = 'ledger_app' AND table_name = 'ledger_entry' ORDER BY 1"))
                .extracting(row -> row.get("privilege_type")).containsExactly("INSERT", "SELECT");

        assertThat(report.query("entries are unchanged",
                "SELECT id, account_id, direction, amount FROM ledger_entry WHERE business_id = ? ORDER BY id", ref))
                .isEqualTo(before);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(10_000);
    }
}
