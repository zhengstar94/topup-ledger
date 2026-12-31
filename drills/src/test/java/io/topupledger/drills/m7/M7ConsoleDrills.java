package io.topupledger.drills.m7;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.m6.M6Base;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.drills.support.KafkaBroker;
import io.topupledger.outbox.OutboxRelay.Result;
import io.topupledger.topup.TopupInquiryJob;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The read-only console: it shows the whole story of one reference and reading it changes nothing. */
@Tag("m7")
class M7ConsoleDrills extends M6Base {

    private static final List<String> SECRETS = List.of(DrillConfig.APP_PASSWORD, DrillConfig.RECON_PASSWORD,
            DrillConfig.MIGRATOR_PASSWORD, DrillConfig.ADMIN_PASSWORD, "jdbc:", "password", "passwd", "secret",
            "lease_token", "claim_token", "request_hash", "response_body", "\"payload\"");

    /** Tables the snapshot has to cover at least; the snapshot itself takes every table of the schema. */
    private static final List<String> REQUIRED_TABLES = List.of("ledger_entry", "ledger_transaction", "wallet",
            "account", "topup_order", "reversal_order", "transfer_order", "idempotency_record", "outbox_event",
            "consumed_event", "wallet_activity", "recon_batch", "recon_file_line", "recon_judgment",
            "recon_judgment_history", "recon_case", "recon_case_history");

    private record Snapshot(Map<String, String> digests, Map<String, Long> rowCounts, Map<String, String> content) {}

    /**
     * Every table of the public schema, every column, rows ordered by the primary key. The content is
     * the rows as text; the digest is SHA-256 over that text. Read with the owner role, outside the
     * application.
     */
    private Snapshot snapshot() {
        Map<String, String> digests = new TreeMap<>();
        Map<String, Long> counts = new TreeMap<>();
        Map<String, String> content = new TreeMap<>();
        List<Map<String, Object>> tables = env.db.owner().queryForList(
                """
                SELECT c.relname AS tbl,
                       (SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY array_position(i.indkey::int[], a.attnum::int))
                          FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                         WHERE i.indrelid = c.oid AND i.indisprimary) AS pk
                  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname
                """);
        for (Map<String, Object> t : tables) {
            String table = (String) t.get("tbl");
            String pk = (String) t.get("pk");
            assertThat(pk).as("primary key of " + table + " (needed for a deterministic order)").isNotBlank();
            List<String> rows = env.db.owner().queryForList(
                    "SELECT to_jsonb(t)::text FROM " + table + " t ORDER BY " + pk, String.class);
            String text = String.join("\n", rows);
            content.put(table, text);
            counts.put(table, (long) rows.size());
            digests.put(table, sha256(text));
        }
        return new Snapshot(digests, counts, content);
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Committed offset of the application's consumer group against the end of each partition. */
    private Map<String, Long> consumerLag() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, DrillConfig.KAFKA_BOOTSTRAP);
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets("wallet-activity-" + env.runId).partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS);
            List<TopicPartition> partitions = admin.describeTopics(List.of(env.topic())).allTopicNames()
                    .get(15, TimeUnit.SECONDS).get(env.topic()).partitions().stream()
                    .map(p -> new TopicPartition(env.topic(), p.partition())).toList();
            Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
            partitions.forEach(p -> latest.put(p, OffsetSpec.latest()));
            var ends = admin.listOffsets(latest).all().get(15, TimeUnit.SECONDS);
            Map<String, Long> lag = new TreeMap<>();
            for (TopicPartition p : partitions) {
                long end = ends.get(p).offset();
                OffsetAndMetadata c = committed.get(p);
                lag.put("partition " + p.partition() + " (end " + end + ")", end - (c == null ? 0 : c.offset()));
            }
            return lag;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read the consumer group offsets", e);
        }
    }

    private Map<String, Object> backgroundWork() {
        return env.db.row(
                """
                SELECT (SELECT COUNT(*) FROM outbox_event WHERE status = 'PENDING') AS outbox_pending,
                       (SELECT COUNT(*) FROM outbox_event WHERE status = 'CLAIMED') AS outbox_claimed,
                       (SELECT COUNT(*) FROM outbox_event WHERE status = 'NEEDS_MANUAL_REPLAY') AS outbox_manual_replay,
                       (SELECT COUNT(*) FROM outbox_event o WHERE o.status = 'SENT' AND NOT EXISTS
                          (SELECT 1 FROM wallet_activity a WHERE a.event_id = o.event_id)) AS sent_but_not_consumed,
                       (SELECT COUNT(*) FROM topup_order WHERE status = 'PENDING') AS orders_waiting_for_inquiry,
                       (SELECT COUNT(*) FROM idempotency_record WHERE status = 'PROCESSING') AS requests_in_flight,
                       (SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database()
                          AND pid <> pg_backend_pid() AND state <> 'idle') AS database_sessions_not_idle
                """);
    }

    private Resp page(String path) {
        return env.api.http().send("GET", path, Map.of("X-Client-Id", "console"), null);
    }

    @Test
    @Drill(milestone = "m7", scenario = "m7-01-console-reads-everything-and-changes-nothing",
            title = "On data with a top-up posted during a real Kafka outage, recovered delivery, reconciliation "
                    + "differences and two four-eye closes: once the background is quiet, the console page and every "
                    + "GET it uses return 200, the timeline of that reference has every stage, no credential "
                    + "appears, and the full content of every table is identical before and after",
            injectionPoint = "docker stop / docker start of the real Kafka broker container; channel settlement "
                    + "file with differences; then read-only HTTP GET requests only")
    void consoleReadsAndChangesNothing() {
        report.step("Build the story. Reference X: channel succeeded, callback lost -> difference, claimed and "
                + "proposed by operator-a");
        long wallet = env.api.createWallet(CLIENT);
        String x = pendingOrder(wallet, 2_500);
        channelSucceeds(x);
        String mismatch = pendingOrder(wallet, 1_000);
        channelSucceeds(mismatch);
        deliverCallback(mismatch);
        String open = pendingOrder(wallet, 700);
        channelSucceeds(open);
        deliverCallback(open);
        deliverAll();
        env.simApi.generateSettlement(channel, day, differences(List.of(adjustment(mismatch, 1_001L, null, false, 1),
                adjustment(open, 701L, null, false, 1)), List.of()));
        long batch = importNew(channel, day);
        assertThat(typeOf(batch, x)).isEqualTo("CHANNEL_SUCCESS_INTERNAL_NOT_POSTED");
        long caseX = caseId(batch, x);
        long v = ok(claim(OP_A, caseX, 1), "CLAIMED");
        v = ok(propose(OP_A, caseX, v, "INTERNAL_POSTING_EXPECTED", x, "posting expected via inquiry"),
                "PENDING_APPROVAL");

        report.step("The real Kafka broker is stopped. During the outage the inquiry job confirms X and posts it; "
                + "the first delivery attempt fails");
        KafkaBroker.stop();
        boolean restarted = false;
        String eventId;
        try {
            awaitTrue("broker unreachable", () -> KafkaBroker.connectError() != null);
            env.clock.advance(Duration.ofSeconds(121));
            assertThat(env.bean(TopupInquiryJob.class).runOnce()).isEqualTo(1);
            assertThat(statusOf(x)).isEqualTo("SUCCEEDED");
            assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(4_200);
            eventId = (String) events(List.of(x)).get(0).get("event_id");
            env.clock.advance(Duration.ofSeconds(20));
            assertThat(runRelay()).extracting(o -> o.result()).containsExactly(Result.RETRY_SCHEDULED);
            env.clock.advance(Duration.ofSeconds(40));
            JsonNode during = metrics("during the outage");
            assertThat(outbox(during, "outbox_unsent_total_count")).isEqualTo(1);
            assertThat(outbox(during, "outbox_oldest_unsent_age_seconds")).isEqualTo(60);

            report.step("The broker is started again; the next automatic attempt delivers X; it is consumed once");
            KafkaBroker.start();
            restarted = true;
            awaitBrokerBack();
            awaitTrue("event of X sent", () -> {
                relay().runOnce();
                return "SENT".equals(events(List.of(x)).get(0).get("status"));
            });
            awaitConsumed(List.of(eventId));
        } finally {
            if (!restarted) {
                KafkaBroker.start();
                awaitBrokerBack();
            }
        }

        report.step("Rejudge: X is MATCHED v2. The old proposal gets 409, is rejected, made again, and approved "
                + "by operator-b. The amount mismatch is closed with an external voucher by two people");
        env.clock.advance(Duration.ofMinutes(3));
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(1);
        refused(approve(OP_B, caseX, v), 409, "PROPOSAL_STALE");
        v = ok(reject(OP_B, caseX, v, "posted meanwhile; propose again on the current judgment"), "INVESTIGATING");
        v = ok(propose(OP_A, caseX, v, "INTERNAL_POSTING_COMPLETED", x, "posted by the inquiry job; delivered"),
                "PENDING_APPROVAL");
        refused(approve(OP_A, caseX, v), 403, "SELF_APPROVAL_FORBIDDEN");
        ok(approve(OP_B, caseX, v), "RESOLVED_CLOSED");
        long caseM = caseId(batch, mismatch);
        long vm = ok(claim(OP_B, caseM, 1), "CLAIMED");
        vm = ok(propose(OP_B, caseM, vm, "CHANNEL_FEE_DIFFERENCE", "EXT-VOUCHER-7001", "fee kept by the channel"),
                "PENDING_APPROVAL");
        ok(approve(OP_A, caseM, vm), "RESOLVED_CLOSED");
        env.clock.advance(Duration.ofMinutes(10));

        report.step("Wait until the background is quiet: no outbox event pending or claimed, every sent event "
                + "consumed, the Kafka consumer group at the end of every partition, no order waiting for an "
                + "inquiry, no request in flight, no other database session active");
        awaitTrue("background quiet", () -> {
            Map<String, Object> w = backgroundWork();
            return w.values().stream().allMatch(n -> ((Number) n).longValue() == 0)
                    && consumerLag().values().stream().allMatch(l -> l == 0);
        });
        assertThat(relay().runOnce()).as("nothing left for the relay").isEmpty();
        assertThat(env.bean(TopupInquiryJob.class).runOnce()).as("nothing left for the inquiry job").isZero();
        Map<String, Object> quiet = backgroundWork();
        Map<String, Long> lag = consumerLag();
        report.observe("background work before the snapshot", quiet);
        report.observe("Kafka consumer group lag before the snapshot", lag);
        assertThat(quiet.values()).allSatisfy(n -> assertThat(((Number) n).longValue()).isZero());
        assertThat(lag.values()).allSatisfy(l -> assertThat(l).isZero());

        report.step("Snapshot 1: full content of every table (all columns, ordered by primary key), plus the "
                + "target case row and its history rows read separately");
        Snapshot before = snapshot();
        assertThat(before.digests().keySet()).containsAll(REQUIRED_TABLES);
        Map<String, Object> caseBefore = caseRow(caseX);
        List<Map<String, Object>> historyBefore = caseHistory(caseX);
        List<String> historyTextBefore = historyRowsAsText(caseX);
        assertThat(caseBefore).containsEntry("case_status", "RESOLVED_CLOSED");
        assertThat(historyBefore).hasSize(7);
        Map<String, Object> shown = new LinkedHashMap<>();
        before.digests().forEach((t, d) -> shown.put(t, before.rowCounts().get(t) + " rows, sha256 " + d));
        report.observe("snapshot 1", shown);
        report.observe("target case before", caseBefore);

        report.step("GET the console page; it is one self-contained file and can only GET");
        Resp html = page("/console.html");
        assertThat(html.status()).isEqualTo(200);
        assertThat(html.header("Content-Type")).startsWith("text/html");
        String source = html.raw();
        assertThat(source).doesNotContainPattern("(?i)<form").doesNotContainPattern("(?i)<script[^>]+src=")
                .doesNotContainPattern("(?i)<link[^>]+href=").doesNotContainPattern("(?i)<img")
                .doesNotContainPattern("(?i)https?://").doesNotContain("XMLHttpRequest", "sendBeacon", "WebSocket");
        List<String> methods = new ArrayList<>();
        Matcher m = Pattern.compile("method:\\s*\"([A-Z]+)\"").matcher(source);
        while (m.find()) {
            methods.add(m.group(1));
        }
        assertThat(methods).as("HTTP methods the page can use").containsExactly("GET");
        assertThat(source).doesNotContainPattern("\"(POST|PUT|PATCH|DELETE)\"");
        assertThat(Pattern.compile("fetch\\(").matcher(source).results().count()).as("fetch call sites").isEqualTo(1);
        assertThat(source).doesNotContainPattern("(?i)/(claim|approve|reject|reopen|proposals|notes|rejudge|replay|import)\\b");
        Set<String> apiPaths = new LinkedHashSet<>();
        Matcher p = Pattern.compile("\"(/api/[a-z/\\-]+)\"").matcher(source);
        while (p.find()) {
            apiPaths.add(p.group(1));
        }
        report.observe("API paths named in the page", apiPaths);
        assertThat(apiPaths).containsExactlyInAnyOrder("/api/ops/metrics", "/api/console/wallets",
                "/api/console/ledger-entries", "/api/console/wallet-activity", "/api/ops/reconciliation/batches",
                "/api/ops/reconciliation/batches/", "/api/ops/reconciliation/cases",
                "/api/ops/reconciliation/cases/", "/api/console/references", "/api/ops/trace/");

        report.step("GET every endpoint the page uses, the way the page calls them, with real IDs");
        Map<String, Resp> answers = new LinkedHashMap<>();
        answers.put("/console.html", html);
        for (String path : List.of("/api/ops/metrics", "/api/console/wallets", "/api/console/ledger-entries",
                "/api/console/ledger-entries?walletId=" + wallet, "/api/console/wallet-activity",
                "/api/console/wallet-activity?walletId=" + wallet, "/api/ops/reconciliation/batches",
                "/api/ops/reconciliation/batches/" + batch + "/judgments", "/api/ops/reconciliation/cases",
                "/api/ops/reconciliation/cases/" + caseX, "/api/ops/reconciliation/cases/" + caseM,
                "/api/console/references", "/api/ops/trace/" + x, "/api/ops/trace/" + mismatch)) {
            answers.put(path, page(path));
        }
        Map<String, Object> statuses = new LinkedHashMap<>();
        answers.forEach((path, r) -> statuses.put(path, r.status() + " (" + r.raw().length() + " chars)"));
        report.observe("GET answers", statuses);
        answers.forEach((path, r) -> {
            assertThat(r.status()).as(path).isEqualTo(200);
            assertThat(r.raw()).as("no credential or raw internal payload in " + path)
                    .doesNotContainIgnoringCase(SECRETS.toArray(new String[0]));
        });

        report.step("What the page shows is what the database holds");
        JsonNode wallets = answers.get("/api/console/wallets").body();
        JsonNode mine = null;
        for (JsonNode w : wallets) {
            if (w.get("wallet_id").asLong() == wallet) {
                mine = w;
            }
        }
        assertThat(mine).isNotNull();
        assertThat(mine.get("balance").asLong()).isEqualTo(4_200);
        assertThat(mine.get("balance_from_entries").asLong()).isEqualTo(4_200);
        assertThat(answers.get("/api/console/ledger-entries?walletId=" + wallet).body()).hasSize(6);
        assertThat(answers.get("/api/console/wallet-activity?walletId=" + wallet).body()).hasSize(3);
        assertThat(answers.get("/api/ops/reconciliation/batches/" + batch + "/judgments").body()).hasSize(3);
        JsonNode metricsNow = answers.get("/api/ops/metrics").body();
        assertOutbox(metricsNow, 0, 0, 0, 0, 0);
        assertThat(recon(metricsNow, "recon_unresolved_case_count")).isEqualTo(1);
        JsonNode refs = answers.get("/api/console/references").body();
        JsonNode refX = null;
        for (JsonNode r : refs) {
            if (r.get("merchant_reference").asText().equals(x)) {
                refX = r;
            }
        }
        assertThat(refX).isNotNull();
        assertThat(refX.get("outbox").asText()).isEqualTo("TOPUP_SUCCEEDED:SENT/2");
        assertThat(refX.get("judgments").asText()).isEqualTo("MATCHED v2");
        assertThat(refX.get("cases").asText()).isEqualTo("RESOLVED_CLOSED");

        report.step("The timeline of X has every stage, from the order through the outage and recovery to the "
                + "four-eye close, with the real nodes");
        JsonNode trace = answers.get("/api/ops/trace/" + x).body();
        List<String> stages = new ArrayList<>();
        List<String> lines = new ArrayList<>();
        for (JsonNode n : trace.get("timeline")) {
            stages.add(n.get("stage").asText());
            lines.add(n.get("at").asText() + "  " + n.get("stage").asText() + "  " + n.get("what").asText());
        }
        report.observe("timeline of X", lines);
        assertThat(stages).contains("REQUEST", "ORDER", "INQUIRY", "CONFIRMATION", "POSTING", "OUTBOX_WRITTEN",
                "OUTBOX_ATTEMPT", "OUTBOX_SENT", "CONSUMED", "RECON_JUDGED", "RECON_REJUDGED", "CASE");
        assertThat(stages.stream().filter("CASE"::equals).count()).isEqualTo(7);
        String all = String.join("\n", lines);
        assertThat(all).contains("acknowledged by Kafka after 2 attempt(s)")
                .contains("CHANNEL_SUCCESS_INTERNAL_NOT_POSTED -> MATCHED (judgment version 2)")
                .contains("PROPOSAL_SUBMITTED by " + OP_A).contains("SYSTEM_FACT_CHANGED")
                .contains("REJECTED by " + OP_B).contains("APPROVED by " + OP_B)
                .contains("maker " + OP_A + ", checker " + OP_B);
        assertThat(trace.get("outboxEvents").get(0).get("event_id").asText()).isEqualTo(eventId);
        assertThat(trace.get("outboxEvents").get(0).get("attempts").asInt()).isEqualTo(2);
        assertThat(trace.get("consumedMessages")).hasSize(1);
        assertThat(trace.get("reconciliationCases").get(0).get("caseView").get("caseStatus").asText())
                .isEqualTo("RESOLVED_CLOSED");

        report.step("The console's own endpoints accept GET only");
        Map<String, Object> writes = new LinkedHashMap<>();
        for (String path : List.of("/api/console/wallets", "/api/console/ledger-entries",
                "/api/console/wallet-activity", "/api/console/references", "/api/ops/metrics")) {
            for (String method : List.of("POST", "PUT", "DELETE", "PATCH")) {
                Resp r = env.api.http().send(method, path, Map.of("X-Client-Id", "console"), Map.of());
                writes.put(method + " " + path, r.status());
                assertThat(r.status()).as(method + " " + path).isEqualTo(405);
            }
        }
        report.observe("non-GET requests", writes);

        report.step("Snapshot 2, same order: every table is identical to snapshot 1, row for row and byte for byte");
        assertThat(backgroundWork().values()).allSatisfy(n -> assertThat(((Number) n).longValue()).isZero());
        Snapshot after = snapshot();
        Map<String, Object> compared = new LinkedHashMap<>();
        after.digests().forEach((t, d) -> compared.put(t, after.rowCounts().get(t) + " rows, sha256 " + d
                + (d.equals(before.digests().get(t)) ? "  = snapshot 1" : "  DIFFERENT")));
        report.observe("snapshot 2", compared);
        assertThat(after.digests().keySet()).isEqualTo(before.digests().keySet());
        for (String table : before.content().keySet()) {
            assertThat(after.content().get(table)).as("full content of " + table).isEqualTo(before.content().get(table));
        }
        assertThat(after.digests()).isEqualTo(before.digests());
        assertThat(after.rowCounts()).isEqualTo(before.rowCounts());

        report.step("The target case, checked on its own: status, version, conclusion and every history row "
                + "are unchanged");
        Map<String, Object> caseAfter = caseRow(caseX);
        List<Map<String, Object>> historyAfter = caseHistory(caseX);
        report.observe("target case after", caseAfter);
        assertThat(caseAfter.get("case_status")).isEqualTo(caseBefore.get("case_status")).isEqualTo("RESOLVED_CLOSED");
        assertThat(caseAfter.get("version")).isEqualTo(caseBefore.get("version"));
        assertThat(caseAfter.get("resolution_conclusion")).isEqualTo(caseBefore.get("resolution_conclusion"))
                .isEqualTo("posted by the inquiry job; delivered");
        assertThat(caseAfter).isEqualTo(caseBefore);
        assertThat(historyAfter).hasSize(7).isEqualTo(historyBefore);
        assertThat(historyRowsAsText(caseX)).as("history rows of the target case, every column")
                .hasSize(7).isEqualTo(historyTextBefore);
    }

    private List<String> historyRowsAsText(long caseId) {
        return env.db.owner().queryForList("SELECT to_jsonb(h)::text FROM recon_case_history h "
                + "WHERE case_id = ? ORDER BY id", String.class, caseId);
    }

    private void awaitBrokerBack() {
        long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        while (System.nanoTime() < deadline) {
            if (KafkaBroker.connectError() == null && KafkaBroker.topicReady(env.topic())) {
                return;
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("The Kafka broker did not come back within 120 s");
    }
}
