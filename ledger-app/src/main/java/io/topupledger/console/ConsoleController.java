package io.topupledger.console;

import io.topupledger.common.DataSourceConfig;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read-only lists for the demo console page. GET only, SELECT only, explicit column lists: no
 * payloads, stored responses, lease or claim tokens. The page gets everything else from the
 * existing read endpoints (metrics, reconciliation, cases, trace).
 */
@RestController
@RequestMapping("/api/console")
public class ConsoleController {

    private static final int MAX_ROWS = 200;

    private final JdbcTemplate jdbc;
    /** Read access to both the ledger tables and the reconciliation tables (SELECT only on the ledger). */
    private final JdbcTemplate reconJdbc;

    public ConsoleController(JdbcTemplate jdbc, @Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate reconJdbc) {
        this.jdbc = jdbc;
        this.reconJdbc = reconJdbc;
    }

    /** Wallets with their stored balance and the balance derived from the entries; the two must be equal. */
    @GetMapping("/wallets")
    public List<Map<String, Object>> wallets() {
        return rows(
                """
                SELECT w.account_id AS wallet_id, w.currency, w.balance,
                       COALESCE((SELECT SUM(CASE WHEN e.direction = 'CREDIT' THEN e.amount ELSE -e.amount END)
                                   FROM ledger_entry e WHERE e.account_id = w.account_id), 0) AS balance_from_entries,
                       (SELECT COUNT(*) FROM ledger_entry e WHERE e.account_id = w.account_id) AS entry_count,
                       w.created_at, w.updated_at
                  FROM wallet w ORDER BY w.account_id DESC LIMIT ?
                """, MAX_ROWS);
    }

    /** The newest entries, both lines of every posting, with the account each line belongs to. */
    @GetMapping("/ledger-entries")
    public List<Map<String, Object>> ledgerEntries(@RequestParam(required = false) Long walletId) {
        return rows(
                """
                SELECT e.id AS entry_id, e.transaction_id, e.line_no, t.type AS transaction_type, e.account_id,
                       a.type AS account_type, a.channel AS account_channel, e.direction, e.amount, e.currency,
                       e.business_id, e.created_at
                  FROM ledger_entry e
                  JOIN ledger_transaction t ON t.id = e.transaction_id
                  JOIN account a ON a.id = e.account_id
                 WHERE (?::bigint IS NULL OR e.transaction_id IN
                        (SELECT x.transaction_id FROM ledger_entry x WHERE x.account_id = ?::bigint))
                 ORDER BY e.transaction_id DESC, e.line_no LIMIT ?
                """, walletId, walletId, MAX_ROWS);
    }

    /** What the Kafka consumer built from the events, newest first. */
    @GetMapping("/wallet-activity")
    public List<Map<String, Object>> walletActivity(@RequestParam(required = false) Long walletId) {
        return rows(
                """
                SELECT a.event_id, a.event_seq, a.wallet_id, a.event_type, a.business_id, a.amount_delta, a.currency,
                       a.occurred_at, a.recorded_at, c.delivery_count
                  FROM wallet_activity a JOIN consumed_event c ON c.event_id = a.event_id
                 WHERE (?::bigint IS NULL OR a.wallet_id = ?::bigint)
                 ORDER BY a.event_seq DESC LIMIT ?
                """, walletId, walletId, MAX_ROWS);
    }

    /**
     * Top-up references to pick a timeline from, newest first, each with a short summary of how far
     * it got: order, delivery, reconciliation, case.
     */
    @GetMapping("/references")
    public List<Map<String, Object>> references() {
        return rows(reconJdbc,
                """
                SELECT o.merchant_reference, o.channel, o.wallet_id, o.amount, o.currency, o.status AS order_status,
                       o.resend_count, o.created_at,
                       (SELECT string_agg(x.event_type || ':' || x.status || '/' || x.attempts, ', ' ORDER BY x.id)
                          FROM outbox_event x WHERE x.business_id = o.merchant_reference) AS outbox,
                       (SELECT COALESCE(MAX(x.attempts), 0)
                          FROM outbox_event x WHERE x.business_id = o.merchant_reference) AS max_delivery_attempts,
                       (SELECT string_agg(j.judgment_type || ' v' || j.judgment_version, ', ' ORDER BY j.id)
                          FROM recon_judgment j
                         WHERE j.channel = o.channel AND j.merchant_reference = o.merchant_reference) AS judgments,
                       (SELECT string_agg(c.case_status, ', ' ORDER BY c.id)
                          FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
                         WHERE j.channel = o.channel AND j.merchant_reference = o.merchant_reference) AS cases
                  FROM topup_order o ORDER BY o.id DESC LIMIT ?
                """, MAX_ROWS);
    }

    private List<Map<String, Object>> rows(String sql, Object... args) {
        return rows(jdbc, sql, args);
    }

    private static List<Map<String, Object>> rows(JdbcTemplate jdbc, String sql, Object... args) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> row : jdbc.queryForList(sql, args)) {
            Map<String, Object> clean = new LinkedHashMap<>();
            row.forEach((k, v) -> clean.put(k, v instanceof Timestamp t ? t.toInstant().toString()
                    : v instanceof UUID u ? u.toString() : v));
            out.add(clean);
        }
        return out;
    }
}
