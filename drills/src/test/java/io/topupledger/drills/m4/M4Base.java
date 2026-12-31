package io.topupledger.drills.m4;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;

/** Shared steps of the reconciliation drills. Every scenario gets its own channel and a fresh UTC day. */
public abstract class M4Base extends DrillBase {

    protected static final String OPS = "/api/ops/reconciliation";

    protected String channel;
    protected LocalDate day;

    /** Each scenario starts at 10:00 UTC of a day no earlier scenario has touched. */
    @BeforeEach
    void freshDay() {
        LocalDate today = env.clock.instant().atOffset(ZoneOffset.UTC).toLocalDate();
        day = today.plusDays(5);
        env.clock.set(day.atTime(10, 0).toInstant(ZoneOffset.UTC));
        channel = env.newChannel();
    }

    protected Instant at(LocalDate d, int hour, int minute) {
        return d.atTime(hour, minute).toInstant(ZoneOffset.UTC);
    }

    /** The first instant after the end of UTC day D+1. */
    protected Instant afterCutoff(LocalDate d) {
        return d.plusDays(2).atStartOfDay(ZoneOffset.UTC).toInstant().plus(Duration.ofSeconds(1));
    }

    // ---- building internal orders in a known state -------------------------------------------------

    /** Creates a top-up; the channel accepts it. Internal: PENDING. Channel: ACCEPTED. */
    protected String pendingOrder(long wallet, long amount) {
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        return r.body().get("merchantReference").asText();
    }

    /** The channel completes the order as SUCCEEDED on its side; no callback reaches the ledger. */
    protected void channelSucceeds(String ref) {
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
    }

    protected void deliverCallback(String ref) {
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
    }

    protected long topupId(String ref) {
        return ((Number) env.db.row("SELECT id FROM topup_order WHERE merchant_reference = ?", ref).get("id"))
                .longValue();
    }

    protected String statusOf(String ref) {
        return (String) env.db.row("SELECT status FROM topup_order WHERE merchant_reference = ?", ref).get("status");
    }

    // ---- reconciliation API ------------------------------------------------------------------------

    protected Resp importFile(String ch, LocalDate d) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", ch);
        body.put("settlementDay", d.toString());
        return env.api.post(CLIENT, null, OPS + "/batches", body);
    }

    protected long importNew(String ch, LocalDate d) {
        Resp r = importFile(ch, d);
        assertThat(r.status()).as("import answer %s", r.raw()).isEqualTo(201);
        assertThat(r.body().get("batch").get("status").asText()).isEqualTo("ACTIVE");
        return r.body().get("batch").get("batchId").asLong();
    }

    protected Resp rejudge(long batchId) {
        return env.api.post(CLIENT, null, OPS + "/batches/" + batchId + "/rejudge", null);
    }

    /** The single primary judgment of the order in the batch, or null if there is none. */
    protected Map<String, Object> judgment(long batchId, String ref) {
        List<Map<String, Object>> rows = env.db.rows(
                "SELECT id, judgment_type, direction, notes, tracking_status FROM recon_judgment "
                        + "WHERE batch_id = ? AND merchant_reference = ?", batchId, ref);
        assertThat(rows).as("primary judgments for %s in batch %d", ref, batchId).hasSizeLessThanOrEqualTo(1);
        return rows.isEmpty() ? null : rows.get(0);
    }

    protected String typeOf(long batchId, String ref) {
        Map<String, Object> j = judgment(batchId, ref);
        return j == null ? null : (String) j.get("judgment_type");
    }

    protected long counts(String table) {
        return env.db.count("SELECT COUNT(*) FROM " + table);
    }

    protected Map<String, Object> reconCounts() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("batches", counts("recon_batch"));
        m.put("judgments", counts("recon_judgment"));
        m.put("history", counts("recon_judgment_history"));
        return m;
    }

    /** Ledger facts that reconciliation must never change. */
    protected Map<String, Object> ledgerFingerprint() {
        return env.db.row(
                """
                SELECT (SELECT COUNT(*) FROM ledger_entry) AS entries,
                       (SELECT COUNT(*) FROM ledger_transaction) AS transactions,
                       (SELECT COALESCE(SUM(balance), 0) FROM wallet) AS balances,
                       (SELECT COUNT(*) FROM outbox_event) AS outbox_events,
                       (SELECT string_agg(status, ',' ORDER BY id) FROM topup_order) AS order_states
                """);
    }

    // ---- file differences --------------------------------------------------------------------------

    protected static Map<String, Object> adjustment(String ref, Long amount, String txnId, boolean omit, int copies) {
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("merchantReference", ref);
        a.put("amount", amount);
        a.put("channelTxnId", txnId);
        a.put("omit", omit);
        a.put("copies", copies);
        return a;
    }

    protected static Map<String, Object> extra(String ref, String txnId, long amount, Instant completedAt,
                                               int copies) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("merchantReference", ref);
        e.put("channelTxnId", txnId);
        e.put("amount", amount);
        e.put("completedAt", completedAt.toString());
        e.put("copies", copies);
        return e;
    }

    protected static Map<String, Object> differences(List<Map<String, Object>> adjustments,
                                                     List<Map<String, Object>> extras) {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("adjustments", adjustments == null ? new ArrayList<>() : adjustments);
        d.put("extraRecords", extras == null ? new ArrayList<>() : extras);
        return d;
    }

    protected static List<String> texts(JsonNode array) {
        List<String> out = new ArrayList<>();
        array.forEach(n -> out.add(n.asText()));
        return out;
    }
}
