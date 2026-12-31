package io.topupledger.trace;

import io.topupledger.common.ApiException;
import io.topupledger.common.ClientIds;
import io.topupledger.reconciliation.CaseService;
import io.topupledger.reconciliation.ReconciliationService;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Follows one business ID (a top-up's merchant_reference, a reversal reference or a transfer
 * reference) through the request, the order, the entries, the outbox events, the consumed messages
 * and the reconciliation judgments. Read-only.
 */
@RestController
@RequestMapping("/api/ops/trace")
public class TraceController {

    private final JdbcTemplate jdbc;
    private final ReconciliationService reconciliation;

    private final CaseService caseService;

    public TraceController(JdbcTemplate jdbc, ReconciliationService reconciliation, CaseService caseService) {
        this.caseService = caseService;
        this.jdbc = jdbc;
        this.reconciliation = reconciliation;
    }

    @GetMapping("/{businessId}")
    public Map<String, Object> trace(@RequestHeader(ClientIds.HEADER) String clientId,
                                     @PathVariable String businessId) {
        ClientIds.require(clientId);

        List<Map<String, Object>> topups = rows("SELECT * FROM topup_order WHERE merchant_reference = ?", businessId);
        List<Map<String, Object>> reversals = rows(
                "SELECT * FROM reversal_order WHERE reversal_reference = ? OR merchant_reference = ? ORDER BY id",
                businessId, businessId);
        List<Map<String, Object>> transfers = rows("SELECT * FROM transfer_order WHERE transfer_reference = ?",
                businessId);

        // The business ID itself plus the IDs directly tied to it (a top-up and its reversal).
        Set<String> ids = new LinkedHashSet<>();
        ids.add(businessId);
        reversals.forEach(r -> {
            ids.add((String) r.get("reversal_reference"));
            ids.add((String) r.get("merchant_reference"));
        });
        if (topups.isEmpty() && !reversals.isEmpty()) {
            topups = rows("SELECT * FROM topup_order WHERE merchant_reference = ?",
                    reversals.get(0).get("merchant_reference"));
        }
        String[] idArray = ids.toArray(new String[0]);

        List<Map<String, Object>> requests = new ArrayList<>();
        addRequests(requests, topups);
        addRequests(requests, reversals);
        addRequests(requests, transfers);

        List<Map<String, Object>> transactions = rows(
                "SELECT * FROM ledger_transaction WHERE business_id = ANY (?) ORDER BY id", (Object) idArray);
        List<Map<String, Object>> entries = rows(
                "SELECT * FROM ledger_entry WHERE business_id = ANY (?) ORDER BY transaction_id, line_no",
                (Object) idArray);
        List<Map<String, Object>> outbox = rows(
                """
                SELECT event_id, id AS event_seq, event_type, business_id, wallet_id, status, attempts, replay_count,
                       created_at, last_claimed_at, next_attempt_at, claim_expires_at, last_error, sent_at
                  FROM outbox_event WHERE business_id = ANY (?) ORDER BY id
                """, (Object) idArray);
        // What reached the consumer: the Kafka record first applied (topic/partition/offset, taken from the
        // message whose headers carried this event_id and business_id) and the resulting activity line.
        List<Map<String, Object>> messages = rows(
                """
                SELECT a.event_id, a.business_id, a.event_type, a.wallet_id, a.amount_delta, a.occurred_at,
                       a.recorded_at, c.first_topic AS kafka_topic, c.first_partition AS kafka_partition,
                       c.first_offset AS kafka_offset, c.delivery_count
                  FROM wallet_activity a JOIN consumed_event c ON c.event_id = a.event_id
                 WHERE a.business_id = ANY (?) ORDER BY a.event_seq
                """, (Object) idArray);
        List<Map<String, Object>> exceptions = rows(
                "SELECT * FROM exception_record WHERE business_id = ANY (?) ORDER BY id", (Object) idArray);

        List<ReconciliationService.JudgmentDetail> judgments = new ArrayList<>();
        List<CaseService.CaseDetail> cases = new ArrayList<>();
        for (String id : ids) {
            reconciliation.judgmentsByReference(id)
                    .forEach(j -> judgments.add(reconciliation.judgmentDetail(j.judgmentId())));
            cases.addAll(caseService.detailsByReference(id));
        }

        if (topups.isEmpty() && reversals.isEmpty() && transfers.isEmpty() && judgments.isEmpty()) {
            throw ApiException.notFound("BUSINESS_ID_NOT_FOUND", "Nothing is known about business ID " + businessId);
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("businessId", businessId);
        out.put("relatedBusinessIds", ids);
        out.put("requests", requests);
        out.put("topupOrders", topups);
        out.put("reversalOrders", reversals);
        out.put("transferOrders", transfers);
        out.put("ledgerTransactions", transactions);
        out.put("ledgerEntries", entries);
        out.put("outboxEvents", outbox);
        out.put("consumedMessages", messages);
        out.put("exceptionRecords", exceptions);
        out.put("reconciliationJudgments", judgments);
        out.put("reconciliationCases", cases);
        out.put("timeline", timeline(requests, topups, reversals, transfers, transactions, entries, outbox, messages,
                judgments, cases));
        return out;
    }

    /**
     * The same facts as one list in time order: request, order, inquiry, confirmation, posting,
     * outbox write / attempt / sent, consumption, judgment, rejudge, case actions.
     */
    private static List<Map<String, Object>> timeline(
            List<Map<String, Object>> requests, List<Map<String, Object>> topups,
            List<Map<String, Object>> reversals, List<Map<String, Object>> transfers,
            List<Map<String, Object>> transactions, List<Map<String, Object>> entries,
            List<Map<String, Object>> outbox, List<Map<String, Object>> messages,
            List<ReconciliationService.JudgmentDetail> judgments, List<CaseService.CaseDetail> cases) {
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (Map<String, Object> r : requests) {
            node(nodes, r.get("created_at"), "REQUEST", "idempotent request received: " + r.get("operation")
                    + ", key " + r.get("idempotency_key"), r.get("idempotency_key"));
            node(nodes, r.get("completed_at"), "REQUEST", "request answered with HTTP " + r.get("response_status")
                    + " (stored for replays of the same key)", r.get("idempotency_key"));
        }
        for (Map<String, Object> o : topups) {
            Object ref = o.get("merchant_reference");
            node(nodes, o.get("created_at"), "ORDER", "top-up order created PENDING: amount " + o.get("amount") + " "
                    + o.get("currency") + ", channel " + o.get("channel") + ", submit result "
                    + o.get("last_submit_result"), ref);
            node(nodes, o.get("last_inquiry_at"), "INQUIRY", "last inquiry at the channel: result "
                    + o.get("last_inquiry_result") + ", resends so far " + o.get("resend_count")
                    + (Boolean.TRUE.equals(o.get("needs_manual_handling")) ? ", needs manual handling" : ""), ref);
            node(nodes, o.get("confirmation_received_at"), "CONFIRMATION", "channel confirmation applied: order "
                    + o.get("status") + ", channel txn " + o.get("channel_txn_id") + ", channel completed at "
                    + o.get("channel_completed_at"), ref);
        }
        for (Map<String, Object> o : reversals) {
            node(nodes, o.get("created_at"), "ORDER", "reversal order created: " + o.get("status"),
                    o.get("reversal_reference"));
        }
        for (Map<String, Object> o : transfers) {
            node(nodes, o.get("created_at"), "ORDER", "transfer order created: amount " + o.get("amount"),
                    o.get("transfer_reference"));
        }
        for (Map<String, Object> t : transactions) {
            List<String> lines = entries.stream().filter(e -> t.get("id").equals(e.get("transaction_id")))
                    .map(e -> e.get("direction") + " account " + e.get("account_id") + " " + e.get("amount")).toList();
            node(nodes, t.get("created_at"), "POSTING", t.get("type") + " posted, ledger transaction " + t.get("id")
                    + ": " + String.join("; ", lines), t.get("business_id"));
        }
        for (Map<String, Object> e : outbox) {
            node(nodes, e.get("created_at"), "OUTBOX_WRITTEN", e.get("event_type") + " written to the outbox in the "
                    + "posting transaction", e.get("event_id"));
            if (e.get("last_claimed_at") != null) {
                node(nodes, e.get("last_claimed_at"), "OUTBOX_ATTEMPT", "latest delivery attempt (attempt "
                        + e.get("attempts") + ", replays " + e.get("replay_count") + ")"
                        + (e.get("last_error") == null ? "" : ", last error: " + e.get("last_error")),
                        e.get("event_id"));
            }
            if (e.get("sent_at") != null) {
                node(nodes, e.get("sent_at"), "OUTBOX_SENT", e.get("event_type") + " acknowledged by Kafka after "
                        + e.get("attempts") + " attempt(s)", e.get("event_id"));
            } else {
                node(nodes, e.get("next_attempt_at"), "OUTBOX_WAITING", e.get("event_type") + " not sent yet: status "
                        + e.get("status") + ", " + e.get("attempts") + " attempt(s), next attempt not before this time"
                        + (e.get("last_error") == null ? "" : ", last error: " + e.get("last_error")),
                        e.get("event_id"));
            }
        }
        for (Map<String, Object> m : messages) {
            node(nodes, m.get("recorded_at"), "CONSUMED", m.get("event_type") + " applied to the wallet activity: "
                    + m.get("amount_delta") + " (Kafka " + m.get("kafka_topic") + "/" + m.get("kafka_partition") + "@"
                    + m.get("kafka_offset") + ", deliveries seen " + m.get("delivery_count") + ")", m.get("event_id"));
        }
        for (ReconciliationService.JudgmentDetail d : judgments) {
            ReconciliationService.JudgmentView j = d.judgment();
            // what the judgment was when it was first written, before any rejudge changed it
            String first = d.history().isEmpty() ? j.judgmentType()
                    : "NONE".equals(d.history().get(0).oldType()) ? d.history().get(0).newType()
                    : d.history().get(0).oldType();
            node(nodes, j.createdAt(), "RECON_JUDGED", "batch " + j.batchId() + ": judged " + first,
                    "judgment " + j.judgmentId());
            for (ReconciliationService.HistoryView h : d.history()) {
                if (!"NONE".equals(h.oldType())) {
                    node(nodes, h.changedAt(), "RECON_REJUDGED", "batch " + j.batchId() + ": " + h.oldType() + " -> "
                            + h.newType() + " (judgment version " + h.newVersion() + ")", "judgment " + j.judgmentId());
                }
            }
        }
        for (CaseService.CaseDetail c : cases) {
            for (CaseService.CaseHistoryView h : c.history()) {
                StringBuilder text = new StringBuilder(h.action()).append(" by ").append(h.actorId()).append(": ")
                        .append(h.oldStatus()).append(" -> ").append(h.newStatus()).append(" (case version ")
                        .append(h.caseVersion()).append(", judgment ").append(h.judgmentType()).append(" v")
                        .append(h.judgmentVersion()).append(")");
                if (h.checkerId() != null) {
                    text.append(", maker ").append(h.makerId()).append(", checker ").append(h.checkerId());
                }
                if (h.conclusion() != null) {
                    text.append(", conclusion: ").append(h.conclusion()).append(" [").append(h.classificationCode())
                            .append(", evidence ").append(h.evidenceReference()).append("]");
                }
                if (h.reason() != null) {
                    text.append(", reason: ").append(h.reason());
                }
                node(nodes, h.occurredAt(), "CASE", text.toString(), "case " + c.caseView().caseId());
            }
        }
        // stable sort: rows with the same instant keep the order of the chain above
        nodes.sort(java.util.Comparator.comparing(n -> java.time.Instant.parse((String) n.get("at"))));
        return nodes;
    }

    private static void node(List<Map<String, Object>> nodes, Object at, String stage, String what, Object ref) {
        if (at == null) {
            return;
        }
        Map<String, Object> n = new LinkedHashMap<>();
        n.put("at", at.toString());
        n.put("stage", stage);
        n.put("what", what);
        n.put("ref", String.valueOf(ref));
        nodes.add(n);
    }

    private void addRequests(List<Map<String, Object>> requests, List<Map<String, Object>> orders) {
        for (Map<String, Object> order : orders) {
            requests.addAll(rows(
                    """
                    SELECT client_id, idempotency_key, operation, status, response_status, created_at, completed_at
                      FROM idempotency_record WHERE client_id = ? AND idempotency_key = ?
                    """, order.get("client_id"), order.get("idempotency_key")));
        }
    }

    private List<Map<String, Object>> rows(String sql, Object... args) {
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
