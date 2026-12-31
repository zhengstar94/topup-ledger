package io.topupledger.drills.support;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Global ledger audit, executed after every drill. It recomputes everything from the entries with
 * its own SQL and never calls application code, so it cannot share a bug with the code under test.
 * "The books balance" is only one of the checks: a balanced ledger can still be wrong.
 */
public final class GlobalLedgerAudit {

    public record Check(String name, String description, boolean passed, List<Map<String, Object>> violations) {}

    public record Result(boolean passed, List<Check> checks) {
        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("passed", passed);
            List<Map<String, Object>> list = new ArrayList<>();
            for (Check c : checks) {
                Map<String, Object> cm = new LinkedHashMap<>();
                cm.put("name", c.name());
                cm.put("description", c.description());
                cm.put("passed", c.passed());
                cm.put("violationCount", c.violations().size());
                cm.put("violations", Jsonable.rows(c.violations().stream().limit(10).toList()));
                list.add(cm);
            }
            m.put("checks", list);
            return m;
        }
    }

    private GlobalLedgerAudit() {}

    public static Result run(Db db) {
        List<Check> checks = new ArrayList<>();

        check(db, checks, "TX_BALANCED", "every ledger transaction has equal debit and credit totals",
                """
                SELECT transaction_id,
                       SUM(amount) FILTER (WHERE direction = 'DEBIT')  AS debit,
                       SUM(amount) FILTER (WHERE direction = 'CREDIT') AS credit
                  FROM ledger_entry GROUP BY transaction_id
                HAVING COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0)
                    <> COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)
                """);

        check(db, checks, "TX_HAS_ENTRIES", "every ledger transaction has exactly two entries (one debit, one credit)",
                """
                SELECT t.id, t.type, t.business_id, COUNT(e.id) AS entries
                  FROM ledger_transaction t LEFT JOIN ledger_entry e ON e.transaction_id = t.id
                 GROUP BY t.id, t.type, t.business_id
                HAVING COUNT(e.id) <> 2
                    OR COUNT(e.id) FILTER (WHERE e.direction = 'DEBIT') <> 1
                    OR COUNT(e.id) FILTER (WHERE e.direction = 'CREDIT') <> 1
                """);

        check(db, checks, "WALLET_BALANCE_MATCHES_ENTRIES",
                "each wallet's balance column equals credits minus debits recomputed from its entries",
                """
                SELECT w.account_id, w.balance,
                       COALESCE(SUM(CASE e.direction WHEN 'CREDIT' THEN e.amount ELSE -e.amount END), 0) AS recomputed
                  FROM wallet w LEFT JOIN ledger_entry e ON e.account_id = w.account_id
                 GROUP BY w.account_id, w.balance
                HAVING w.balance <> COALESCE(SUM(CASE e.direction WHEN 'CREDIT' THEN e.amount ELSE -e.amount END), 0)
                """);

        check(db, checks, "NO_NEGATIVE_BALANCE", "no wallet has a negative balance",
                "SELECT account_id, balance FROM wallet WHERE balance < 0");

        check(db, checks, "NO_DUPLICATE_POSTING", "no business operation is posted twice",
                """
                SELECT type, business_id, COUNT(*) AS postings FROM ledger_transaction
                 GROUP BY type, business_id HAVING COUNT(*) > 1
                """);

        check(db, checks, "SUCCEEDED_TOPUP_POSTED_ONCE",
                "every SUCCEEDED top-up has exactly one original posting",
                """
                SELECT o.id, o.merchant_reference, COUNT(t.id) AS postings
                  FROM topup_order o
                  LEFT JOIN ledger_transaction t ON t.type = 'TOPUP' AND t.business_id = o.merchant_reference
                 WHERE o.status = 'SUCCEEDED'
                 GROUP BY o.id, o.merchant_reference HAVING COUNT(t.id) <> 1
                """);

        check(db, checks, "UNSETTLED_TOPUP_NOT_POSTED", "PENDING and FAILED top-ups have no top-up posting",
                """
                SELECT o.id, o.merchant_reference, o.status
                  FROM topup_order o
                  JOIN ledger_transaction t ON t.type = 'TOPUP' AND t.business_id = o.merchant_reference
                 WHERE o.status <> 'SUCCEEDED'
                """);

        check(db, checks, "TOPUP_POSTING_ACCOUNTS",
                "a top-up posting debits the order's channel clearing account and credits the order's wallet "
                        + "with the order amount, and belongs to a SUCCEEDED order",
                """
                SELECT t.id, t.business_id, e.line_no, e.direction, e.amount, e.account_id
                  FROM ledger_transaction t
                  JOIN ledger_entry e ON e.transaction_id = t.id
                  JOIN account a ON a.id = e.account_id
                  LEFT JOIN topup_order o ON o.merchant_reference = t.business_id AND o.status = 'SUCCEEDED'
                 WHERE t.type = 'TOPUP'
                   AND (o.id IS NULL
                        OR e.amount <> o.amount
                        OR e.currency <> o.currency
                        OR NOT ((e.direction = 'DEBIT' AND a.type = 'CHANNEL_CLEARING' AND a.channel = o.channel)
                             OR (e.direction = 'CREDIT' AND a.type = 'CUSTOMER_WALLET' AND a.id = o.wallet_id)))
                """);

        check(db, checks, "SUCCEEDED_REVERSAL_POSTED_ONCE",
                "every SUCCEEDED reversal has exactly one reversing posting",
                """
                SELECT r.id, r.reversal_reference, COUNT(t.id) AS postings
                  FROM reversal_order r
                  LEFT JOIN ledger_transaction t ON t.type = 'REVERSAL' AND t.business_id = r.reversal_reference
                 WHERE r.status = 'SUCCEEDED'
                 GROUP BY r.id, r.reversal_reference HAVING COUNT(t.id) <> 1
                """);

        check(db, checks, "PENDING_REVERSAL_NOT_POSTED", "a reversal waiting for funds has no posting",
                """
                SELECT r.id, r.reversal_reference, r.status
                  FROM reversal_order r
                  JOIN ledger_transaction t ON t.type = 'REVERSAL' AND t.business_id = r.reversal_reference
                 WHERE r.status <> 'SUCCEEDED'
                """);

        check(db, checks, "ONE_REVERSAL_PER_TOPUP", "no top-up is reversed by more than one posting",
                """
                SELECT origin_business_id, COUNT(*) AS postings FROM ledger_transaction
                 WHERE type = 'REVERSAL' GROUP BY origin_business_id HAVING COUNT(*) > 1
                """);

        check(db, checks, "REVERSAL_POSTING_ACCOUNTS",
                "a reversal posting debits the original top-up's wallet and credits its channel clearing account "
                        + "with the full top-up amount, and belongs to a SUCCEEDED reversal of a SUCCEEDED top-up",
                """
                SELECT t.id, t.business_id, e.line_no, e.direction, e.amount, e.account_id
                  FROM ledger_transaction t
                  JOIN ledger_entry e ON e.transaction_id = t.id
                  JOIN account a ON a.id = e.account_id
                  LEFT JOIN reversal_order r ON r.reversal_reference = t.business_id AND r.status = 'SUCCEEDED'
                  LEFT JOIN topup_order o ON o.id = r.topup_id AND o.status = 'SUCCEEDED'
                       AND o.merchant_reference = t.origin_business_id
                 WHERE t.type = 'REVERSAL'
                   AND (o.id IS NULL
                        OR e.amount <> o.amount
                        OR e.currency <> o.currency
                        OR NOT ((e.direction = 'DEBIT' AND a.type = 'CUSTOMER_WALLET' AND a.id = o.wallet_id)
                             OR (e.direction = 'CREDIT' AND a.type = 'CHANNEL_CLEARING' AND a.channel = o.channel)))
                """);

        check(db, checks, "TRANSFER_POSTED_ONCE", "every transfer order has exactly one posting",
                """
                SELECT x.id, x.transfer_reference, COUNT(t.id) AS postings
                  FROM transfer_order x
                  LEFT JOIN ledger_transaction t ON t.type = 'TRANSFER' AND t.business_id = x.transfer_reference
                 GROUP BY x.id, x.transfer_reference HAVING COUNT(t.id) <> 1
                """);

        check(db, checks, "TRANSFER_POSTING_ACCOUNTS",
                "a transfer posting debits the source wallet and credits the destination wallet of its transfer "
                        + "order with the order amount",
                """
                SELECT t.id, t.business_id, e.line_no, e.direction, e.amount, e.account_id
                  FROM ledger_transaction t
                  JOIN ledger_entry e ON e.transaction_id = t.id
                  LEFT JOIN transfer_order x ON x.transfer_reference = t.business_id
                 WHERE t.type = 'TRANSFER'
                   AND (x.id IS NULL
                        OR e.amount <> x.amount
                        OR e.currency <> x.currency
                        OR NOT ((e.direction = 'DEBIT' AND e.account_id = x.from_wallet_id)
                             OR (e.direction = 'CREDIT' AND e.account_id = x.to_wallet_id)))
                """);

        check(db, checks, "OUTBOX_EVENTS_MATCH_POSTINGS",
                "every posting has exactly its outbox events (top-up 1, reversal 1, transfer 2) and no outbox "
                        + "event exists without a posting",
                """
                SELECT 'posting' AS side, t.type, t.business_id, COUNT(o.id) AS events
                  FROM ledger_transaction t
                  LEFT JOIN outbox_event o
                    ON (t.type = 'TOPUP' AND o.event_type = 'TOPUP_SUCCEEDED' AND o.business_id = t.business_id)
                    OR (t.type = 'REVERSAL' AND o.event_type = 'TOPUP_REVERSED'
                        AND o.business_id = t.origin_business_id)
                    OR (t.type = 'TRANSFER' AND o.event_type IN ('TRANSFER_OUT', 'TRANSFER_IN')
                        AND o.business_id = t.business_id)
                 GROUP BY t.id, t.type, t.business_id
                HAVING COUNT(o.id) <> CASE t.type WHEN 'TRANSFER' THEN 2 ELSE 1 END
                UNION ALL
                SELECT 'event', o.event_type, o.business_id, 0
                  FROM outbox_event o
                 WHERE NOT EXISTS (
                       SELECT 1 FROM ledger_transaction t
                        WHERE (t.type = 'TOPUP' AND o.event_type = 'TOPUP_SUCCEEDED'
                               AND o.business_id = t.business_id)
                           OR (t.type = 'REVERSAL' AND o.event_type = 'TOPUP_REVERSED'
                               AND o.business_id = t.origin_business_id)
                           OR (t.type = 'TRANSFER' AND o.event_type IN ('TRANSFER_OUT', 'TRANSFER_IN')
                               AND o.business_id = t.business_id))
                """);

        check(db, checks, "EVENT_APPLIED_AT_MOST_ONCE",
                "every event_id appears at most once in wallet_activity, and every de-duplication record has "
                        + "exactly one activity line",
                """
                SELECT c.event_id, COUNT(a.id) AS activity_lines
                  FROM consumed_event c LEFT JOIN wallet_activity a ON a.event_id = c.event_id
                 GROUP BY c.event_id HAVING COUNT(a.id) <> 1
                UNION ALL
                SELECT a.event_id, COUNT(*) FROM wallet_activity a GROUP BY a.event_id HAVING COUNT(*) > 1
                """);

        check(db, checks, "WALLET_ACTIVITY_MATCHES_OUTBOX",
                "every wallet activity line is the effect of an existing outbox event: same wallet, type, "
                        + "business ID, and an amount with the sign that event type implies",
                """
                SELECT a.event_id, a.event_type, a.wallet_id, a.amount_delta
                  FROM wallet_activity a
                  LEFT JOIN outbox_event o ON o.event_id = a.event_id
                 WHERE o.id IS NULL
                    OR o.wallet_id <> a.wallet_id OR o.event_type <> a.event_type OR o.business_id <> a.business_id
                    OR a.amount_delta <> (o.payload::jsonb ->> 'amount')::bigint
                          * CASE WHEN a.event_type IN ('TOPUP_SUCCEEDED', 'TRANSFER_IN') THEN 1 ELSE -1 END
                """);

        check(db, checks, "RECON_ONE_PRIMARY_JUDGMENT",
                "a batch has at most one primary judgment per (channel, merchant_reference); rejected batches "
                        + "have no judgments and no file lines",
                """
                SELECT j.batch_id, j.merchant_reference, COUNT(*)::text AS problem
                  FROM recon_judgment j GROUP BY j.batch_id, j.channel, j.merchant_reference HAVING COUNT(*) > 1
                UNION ALL
                SELECT b.id, NULL, 'rejected batch has judgments or lines'
                  FROM recon_batch b
                 WHERE b.status = 'REJECTED'
                   AND (EXISTS (SELECT 1 FROM recon_judgment j WHERE j.batch_id = b.id)
                        OR EXISTS (SELECT 1 FROM recon_file_line l WHERE l.batch_id = b.id))
                """);

        check(db, checks, "RECON_BATCH_CHAIN",
                "at most one batch per channel and day is in force; a superseded batch points at the batch that "
                        + "replaced it and that batch points back",
                """
                SELECT b.channel, b.settlement_day::text, 'more than one ACTIVE batch' AS problem
                  FROM recon_batch b WHERE b.status = 'ACTIVE'
                 GROUP BY b.channel, b.settlement_day HAVING COUNT(*) > 1
                UNION ALL
                SELECT b.channel, b.settlement_day::text, 'broken supersede link on batch ' || b.id
                  FROM recon_batch b
                  LEFT JOIN recon_batch n ON n.id = b.superseded_by_batch_id
                 WHERE b.status = 'SUPERSEDED'
                   AND (n.id IS NULL OR n.supersedes_batch_id IS DISTINCT FROM b.id OR n.id <= b.id
                        OR n.channel <> b.channel OR n.settlement_day <> b.settlement_day)
                """);

        check(db, checks, "RECON_HISTORY_MATCHES_JUDGMENT",
                "the latest history row of a judgment ends in the judgment's current type, direction and notes, "
                        + "and every history row records a real change",
                """
                SELECT j.id, j.judgment_type, h.new_type
                  FROM recon_judgment j
                  JOIN recon_judgment_history h ON h.judgment_id = j.id
                 WHERE h.id = (SELECT MAX(h2.id) FROM recon_judgment_history h2 WHERE h2.judgment_id = j.id)
                   AND (h.new_type <> j.judgment_type OR h.new_direction <> j.direction OR h.new_notes <> j.notes)
                UNION ALL
                SELECT h.judgment_id, h.old_type, h.new_type
                  FROM recon_judgment_history h
                 WHERE h.old_type = h.new_type AND h.old_direction = h.new_direction AND h.old_notes = h.new_notes
                """);

        check(db, checks, "KNOWN_TRANSACTION_TYPES", "only known posting types exist",
                "SELECT id, type, business_id FROM ledger_transaction "
                        + "WHERE type NOT IN ('TOPUP', 'REVERSAL', 'TRANSFER')");

        // ---- M5: manual handling of differences (maker-checker) -----------------------------------------
        // Only manually approved cases are held to the approval rules. A judgment that was MATCHED at
        // import has no case, and a difference nobody claimed that the system closed (SYSTEM_CLOSED,
        // e.g. NO_LONGER_APPLICABLE after a cross-day rejudge) needs no conclusion and no checker.

        check(db, checks, "CASE_RESOLVED_HAS_CONCLUSION_AND_APPROVAL",
                "every manually closed case (RESOLVED_CLOSED) has a non-empty conclusion and its latest "
                        + "approval row carries the same maker, checker, judgment version and conclusion",
                """
                SELECT c.id AS case_id, c.case_status, c.resolution_conclusion, h.action AS latest_action
                  FROM recon_case c
                  LEFT JOIN recon_case_history h
                    ON h.id = (SELECT MAX(h2.id) FROM recon_case_history h2
                                WHERE h2.case_id = c.id AND h2.action = 'APPROVED')
                 WHERE c.case_status = 'RESOLVED_CLOSED'
                   AND (c.resolution_conclusion IS NULL OR btrim(c.resolution_conclusion) = ''
                        OR h.id IS NULL
                        OR h.maker_id IS DISTINCT FROM c.resolution_maker_id
                        OR h.checker_id IS DISTINCT FROM c.checker_id
                        OR h.approved_judgment_version IS DISTINCT FROM c.approved_judgment_version
                        OR h.conclusion IS DISTINCT FROM c.resolution_conclusion)
                """);

        check(db, checks, "CASE_APPROVAL_FOUR_EYES",
                "every approval ever recorded was given by someone other than the maker of the proposal it "
                        + "approved (judged per approval row, not against the case's current maker)",
                """
                SELECT a.id AS history_id, a.case_id, a.maker_id, a.checker_id, a.actor_id
                  FROM recon_case_history a
                  LEFT JOIN recon_case_history p
                    ON p.id = (SELECT MAX(p2.id) FROM recon_case_history p2
                                WHERE p2.case_id = a.case_id AND p2.id < a.id AND p2.action = 'PROPOSAL_SUBMITTED')
                 WHERE a.action = 'APPROVED'
                   AND (a.maker_id IS NULL OR a.checker_id IS NULL OR a.maker_id = a.checker_id
                        OR a.actor_type <> 'OPERATOR' OR a.actor_id <> a.checker_id
                        OR p.id IS NULL OR p.actor_id <> a.maker_id OR p.actor_id = a.checker_id)
                """);

        check(db, checks, "CASE_APPROVAL_VERSION_MATCHES_JUDGMENT",
                "every approval is bound to the judgment version that was in force when it was given: the "
                        + "version of the approved proposal, the version snapshot of the approval row and the "
                        + "version derived from the judgment's own history all agree",
                """
                SELECT a.id AS history_id, a.case_id, a.approved_judgment_version, a.judgment_version,
                       p.judgment_version AS proposal_version, in_force.version AS version_in_force
                  FROM recon_case_history a
                  LEFT JOIN recon_case_history p
                    ON p.id = (SELECT MAX(p2.id) FROM recon_case_history p2
                                WHERE p2.case_id = a.case_id AND p2.id < a.id AND p2.action = 'PROPOSAL_SUBMITTED')
                  CROSS JOIN LATERAL (
                        SELECT COALESCE((SELECT jh.new_version FROM recon_judgment_history jh
                                          WHERE jh.judgment_id = a.judgment_id AND jh.event_seq < a.event_seq
                                          ORDER BY jh.event_seq DESC LIMIT 1), 1) AS version) in_force
                 WHERE a.action = 'APPROVED'
                   AND (a.approved_judgment_version IS DISTINCT FROM a.judgment_version
                        OR a.approved_judgment_version IS DISTINCT FROM p.judgment_version
                        OR a.approved_judgment_version IS DISTINCT FROM in_force.version)
                """);

        check(db, checks, "CASE_NO_TIMING_PENDING_APPROVED",
                "no difference was approved for closing (or proposed for closing) while its judgment was "
                        + "TIMING_PENDING, i.e. before the cutoff",
                """
                SELECT h.id AS history_id, h.case_id, h.action, h.judgment_type
                  FROM recon_case_history h
                 WHERE h.action IN ('APPROVED', 'PROPOSAL_SUBMITTED') AND h.judgment_type = 'TIMING_PENDING'
                UNION ALL
                SELECT NULL, c.id, 'RESOLVED_CLOSED', j.judgment_type
                  FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
                 WHERE c.case_status = 'RESOLVED_CLOSED' AND j.judgment_type = 'TIMING_PENDING'
                """);

        check(db, checks, "CASE_STATUS_MATCHES_HISTORY",
                "the case history is an unbroken chain: every row starts in the status the previous row ended "
                        + "in, the last row ends in the case's current status and version",
                """
                SELECT c.id AS case_id, c.case_status, c.version, 'latest history row differs' AS problem
                  FROM recon_case c
                  LEFT JOIN recon_case_history h
                    ON h.id = (SELECT MAX(h2.id) FROM recon_case_history h2 WHERE h2.case_id = c.id)
                 WHERE h.id IS NULL OR h.new_status <> c.case_status OR h.case_version <> c.version
                UNION ALL
                SELECT x.case_id, x.new_status, x.case_version, 'chain broken at history row ' || x.id
                  FROM (SELECT h.*, LAG(h.new_status) OVER w AS prev_status, LAG(h.case_version) OVER w AS prev_version
                          FROM recon_case_history h WINDOW w AS (PARTITION BY h.case_id ORDER BY h.id)) x
                 WHERE x.old_status <> COALESCE(x.prev_status, 'NONE')
                    OR x.case_version < COALESCE(x.prev_version, 1)
                    OR (x.actor_type = 'OPERATOR' AND x.case_version <> COALESCE(x.prev_version, 0) + 1)
                """);

        check(db, checks, "CASE_SYSTEM_CLOSE_ONLY_UNCLAIMED_AND_SETTLED",
                "the system only closes differences nobody claimed whose judgment became MATCHED or "
                        + "NO_LONGER_APPLICABLE; a judgment that was MATCHED from the start has no case",
                """
                SELECT c.id AS case_id, c.case_status, j.judgment_type, 'system-closed but unsettled or claimed' AS problem
                  FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
                 WHERE c.case_status = 'SYSTEM_CLOSED'
                   AND (j.judgment_type NOT IN ('MATCHED', 'NO_LONGER_APPLICABLE')
                        OR EXISTS (SELECT 1 FROM recon_case_history h
                                    WHERE h.case_id = c.id AND h.actor_type = 'OPERATOR'))
                UNION ALL
                SELECT c.id, c.case_status, j.judgment_type, 'case for a judgment that was MATCHED at import'
                  FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
                 WHERE j.judgment_type = 'MATCHED' AND j.judgment_version = 1
                UNION ALL
                SELECT NULL, NULL, j.judgment_type, 'difference without a case: judgment ' || j.id
                  FROM recon_judgment j
                 WHERE j.judgment_type <> 'MATCHED' AND NOT EXISTS (SELECT 1 FROM recon_case c WHERE c.judgment_id = j.id)
                """);

        check(db, checks, "RECON_ROWS_WRITTEN_BY_RECON_ROLE",
                "every reconciliation and case row was last written by the reconciliation database role "
                        + "(stamped by trigger from current_user), never by the transaction role",
                """
                SELECT 'recon_batch' AS tbl, id, executed_db_role FROM recon_batch WHERE executed_db_role <> '%1$s'
                UNION ALL
                SELECT 'recon_judgment', id, executed_db_role FROM recon_judgment WHERE executed_db_role <> '%1$s'
                UNION ALL
                SELECT 'recon_judgment_history', id, executed_db_role FROM recon_judgment_history
                 WHERE executed_db_role <> '%1$s'
                UNION ALL
                SELECT 'recon_case', id, executed_db_role FROM recon_case WHERE executed_db_role <> '%1$s'
                UNION ALL
                SELECT 'recon_case_history', id, executed_db_role FROM recon_case_history
                 WHERE executed_db_role <> '%1$s'
                """.formatted(DrillConfig.RECON_USER));

        boolean passed = checks.stream().allMatch(Check::passed);
        return new Result(passed, checks);
    }

    private static void check(Db db, List<Check> checks, String name, String description, String violationSql) {
        List<Map<String, Object>> violations = db.rows(violationSql);
        checks.add(new Check(name, description, violations.isEmpty(), violations));
    }
}
