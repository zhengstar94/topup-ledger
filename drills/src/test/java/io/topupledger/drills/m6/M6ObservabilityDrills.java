package io.topupledger.drills.m6;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.common.FaultPoints;
import io.topupledger.common.SimulatedCrash;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.drills.support.KafkaBroker;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import io.topupledger.topup.TopupInquiryJob;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Metrics, the upgraded trace, and a real Kafka outage with recovery. */
@Tag("m6")
class M6ObservabilityDrills extends M6Base {

    private String confirmedTopup(long wallet, long amount) {
        String ref = pendingOrder(wallet, amount);
        channelSucceeds(ref);
        deliverCallback(ref);
        return ref;
    }

    @Test
    @Drill(milestone = "m6", scenario = "m6-01-outbox-metrics-cover-every-unsent-state",
            title = "Outbox metrics count PENDING, CLAIMED and NEEDS_MANUAL_REPLAY separately and together; the "
                    + "age of the oldest unsent event follows the injected clock and is 0 once everything is SENT",
            injectionPoint = FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH + " (CRASH): leaves real CLAIMED rows; "
                    + "expired claims with the attempt budget used up become NEEDS_MANUAL_REPLAY")
    void outboxMetrics() {
        assertOutbox(metrics("before"), 0, 0, 0, 0, 0);
        long wallet = env.api.createWallet(CLIENT);
        List<String> refs = List.of(confirmedTopup(wallet, 1_000), confirmedTopup(wallet, 2_000),
                confirmedTopup(wallet, 3_000));
        List<String> ids = events(refs).stream().map(e -> (String) e.get("event_id")).toList();
        assertThat(ids).hasSize(3);

        report.step("Three events written, none delivered: PENDING 3, unsent 3, age 0; 45 s later the age is 45");
        assertOutbox(metrics("3 pending"), 3, 0, 0, 3, 0);
        env.clock.advance(Duration.ofSeconds(45));
        assertOutbox(metrics("3 pending, +45 s"), 3, 0, 0, 3, 45);

        report.step("The relay claims them and dies before publishing: CLAIMED 3, PENDING 0, unsent still 3");
        env.faults().armCrash(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH, 1);
        assertThatThrownBy(() -> relay().runOnce()).isInstanceOf(SimulatedCrash.class);
        collectFaultHits();
        assertOutbox(metrics("3 claimed"), 0, 3, 0, 3, 45);

        report.step("The claims expire (61 s) with the attempt budget used up (restart with max-attempts=1): "
                + "NEEDS_MANUAL_REPLAY 3. PENDING and CLAIMED are 0, yet unsent is 3 and the age keeps growing");
        env.clock.advance(Duration.ofSeconds(61));
        env.setAppProperty("ledger.outbox.max-attempts", 1);
        restartApp();
        try {
            assertThat(runRelay()).isEmpty();
            assertThat(events(refs)).allSatisfy(e -> assertThat(e).containsEntry("status", "NEEDS_MANUAL_REPLAY"));
            assertOutbox(metrics("3 need manual replay"), 0, 0, 3, 3, 106);
            env.clock.advance(Duration.ofHours(2));
            assertThat(runRelay()).isEmpty();
            assertOutbox(metrics("3 need manual replay, +2 h"), 0, 0, 3, 3, 7306);
        } finally {
            env.setAppProperty("ledger.outbox.max-attempts", 5);
            restartApp();
        }

        report.step("An operator replays two of them; they are delivered. One is left: unsent 1, same age");
        for (String id : ids.subList(0, 2)) {
            assertThat(env.api.post(CLIENT, null, "/api/ops/outbox/" + id + "/replay", null).status()).isEqualTo(200);
        }
        assertOutbox(metrics("2 replayed"), 2, 0, 1, 3, 7306);
        assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.SENT, Result.SENT);
        assertOutbox(metrics("2 sent, 1 needs manual replay"), 0, 0, 1, 1, 7306);

        report.step("The last one is replayed and delivered: every figure is 0");
        assertThat(env.api.post(CLIENT, null, "/api/ops/outbox/" + ids.get(2) + "/replay", null).status())
                .isEqualTo(200);
        assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.SENT);
        JsonNode after = metrics("all sent");
        assertOutbox(after, 0, 0, 0, 0, 0);
        assertThat(outbox(after, "outbox_sent_count")).isEqualTo(env.db.count("SELECT COUNT(*) FROM outbox_event"));
        awaitConsumed(ids);
        assertThat(activityPerEvent(ids)).allSatisfy(r -> assertThat(r).containsEntry("activity_lines", 1L));
    }

    @Test
    @Drill(milestone = "m6", scenario = "m6-02-reconciliation-metrics-by-judgment-type-and-case-status",
            title = "Unresolved cases are counted by judgment type and case status; the age of the oldest one "
                    + "follows the injected clock; closing by two people or by the system takes a case out",
            injectionPoint = "channel settlement file with known differences")
    void reconciliationMetrics() {
        long before = recon(metrics("before"), "recon_unresolved_case_count");
        long wallet = env.api.createWallet(CLIENT);
        String mismatchA = confirmedTopup(wallet, 1_000);
        String mismatchB = confirmedTopup(wallet, 1_100);
        String notPosted = pendingOrder(wallet, 1_200);
        channelSucceeds(notPosted);
        String ghost = "GHOST-" + channel + "-1";
        env.simApi.generateSettlement(channel, day, differences(List.of(adjustment(mismatchA, 1_001L, null, false, 1),
                adjustment(mismatchB, 1_101L, null, false, 1)),
                List.of(extra(ghost, "SIMTXN-GHOST-M6", 500, at(day, 9, 0), 1))));
        env.simApi.settlementReady(channel, day);
        env.clock.set(afterCutoff(day));
        long batch = importNew(channel, day);

        report.step("Four differences, nobody has touched them: 4 unresolved, all OPEN, age 0");
        JsonNode m = metrics("after import");
        assertThat(recon(m, "recon_unresolved_case_count")).isEqualTo(before + 4);
        assertThat(breakdown(m, batch)).containsExactlyInAnyOrder("AMOUNT_MISMATCH/OPEN=2",
                "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED/OPEN=1", "INTERNAL_ORDER_MISSING/OPEN=1");

        report.step("One hour later A claims one mismatch and proposes on the other: the breakdown follows");
        env.clock.advance(Duration.ofHours(1));
        long caseA = caseId(batch, mismatchA);
        long caseB = caseId(batch, mismatchB);
        ok(claim(OP_A, caseA, 1), "CLAIMED");
        long vB = ok(claim(OP_A, caseB, 1), "CLAIMED");
        vB = ok(propose(OP_A, caseB, vB, "CHANNEL_FEE_DIFFERENCE", "EXT-TICKET-6001", "fee kept by the channel"),
                "PENDING_APPROVAL");
        m = metrics("+1 h, one claimed, one pending approval");
        assertThat(recon(m, "recon_unresolved_case_count")).isEqualTo(before + 4);
        assertThat(breakdown(m, batch)).containsExactlyInAnyOrder("AMOUNT_MISMATCH/CLAIMED=1",
                "AMOUNT_MISMATCH/PENDING_APPROVAL=1", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED/OPEN=1",
                "INTERNAL_ORDER_MISSING/OPEN=1");
        if (before == 0) {
            assertThat(recon(m, "recon_oldest_unresolved_case_age_seconds")).isEqualTo(3600);
        }
        assertThat(recon(m, "recon_oldest_unresolved_case_age_seconds")).isGreaterThanOrEqualTo(3600);

        report.step("B approves the proposal; the unposted order is confirmed and a rejudge lets the system close "
                + "its unclaimed case: 2 unresolved are left");
        ok(approve(OP_B, caseB, vB), "RESOLVED_CLOSED");
        deliverCallback(notPosted);
        assertThat(rejudge(batch).body().get("changed").asInt()).isEqualTo(1);
        env.clock.advance(Duration.ofMinutes(30));
        m = metrics("+1.5 h, one closed by two people, one closed by the system");
        assertThat(recon(m, "recon_unresolved_case_count")).isEqualTo(before + 2);
        assertThat(breakdown(m, batch)).containsExactlyInAnyOrder("AMOUNT_MISMATCH/CLAIMED=1",
                "INTERNAL_ORDER_MISSING/OPEN=1");
        if (before == 0) {
            assertThat(recon(m, "recon_oldest_unresolved_case_age_seconds")).isEqualTo(5400);
        }

        report.step("The figures equal a direct count in PostgreSQL");
        assertThat(recon(m, "recon_unresolved_case_count")).isEqualTo(env.db.count(
                "SELECT COUNT(*) FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                        + "JOIN recon_batch b ON b.id = j.batch_id WHERE b.status = 'ACTIVE' "
                        + "AND c.case_status NOT IN ('RESOLVED_CLOSED', 'SYSTEM_CLOSED')"));
        deliverAll();
    }

    /** "TYPE/STATUS=count" for the cases of one batch, taken from the metrics answer and checked against SQL. */
    private List<String> breakdown(JsonNode metrics, long batch) {
        List<String> fromSql = env.db.rows(
                "SELECT j.judgment_type || '/' || c.case_status || '=' || COUNT(*) AS line FROM recon_case c "
                        + "JOIN recon_judgment j ON j.id = c.judgment_id WHERE j.batch_id = ? "
                        + "AND c.case_status NOT IN ('RESOLVED_CLOSED', 'SYSTEM_CLOSED') GROUP BY j.judgment_type, "
                        + "c.case_status", batch).stream().map(r -> (String) r.get("line")).toList();
        // the endpoint reports all active batches; this class's earlier scenarios may have left cases of
        // the same type and status, so compare totals per group against a direct count over all batches
        for (JsonNode g : metrics.get("reconciliation").get("recon_unresolved_case_count_by_judgment_and_status")) {
            assertThat(g.get("count").asLong()).isEqualTo(env.db.count(
                    "SELECT COUNT(*) FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                            + "JOIN recon_batch b ON b.id = j.batch_id WHERE b.status = 'ACTIVE' "
                            + "AND j.judgment_type = ? AND c.case_status = ?",
                    g.get("judgmentType").asText(), g.get("caseStatus").asText()));
        }
        return fromSql;
    }

    @Test
    @Drill(milestone = "m6", scenario = "m6-03-trace-one-merchant-reference-end-to-end",
            title = "One merchant_reference traced in one call: request and idempotency record, order with inquiry "
                    + "state, entries, outbox attempts, Kafka consumption, judgments across two batches with "
                    + "history, and the case with its full maker-checker history",
            injectionPoint = "simulated channel: callback withheld, order confirmed by the inquiry job; corrected "
                    + "settlement file imported as a second batch")
    void traceEndToEnd() {
        long wallet = env.api.createWallet(CLIENT);
        String ref = pendingOrder(wallet, 2_500);
        channelSucceeds(ref);
        env.simApi.generateSettlement(channel, day, null);
        long batch1 = importNew(channel, day);
        long caseId = caseId(batch1, ref);
        long v = ok(claim(OP_A, caseId, 1), "CLAIMED");
        v = ok(propose(OP_A, caseId, v, "INTERNAL_POSTING_EXPECTED", ref, "posting expected via inquiry"),
                "PENDING_APPROVAL");
        env.clock.advance(Duration.ofSeconds(121));
        assertThat(env.bean(TopupInquiryJob.class).runOnce()).isGreaterThanOrEqualTo(1);
        assertThat(statusOf(ref)).isEqualTo("SUCCEEDED");
        env.clock.advance(Duration.ofSeconds(5));
        String eventId = (String) events(List.of(ref)).get(0).get("event_id");
        // the inquiry job may also have confirmed orders left pending by earlier scenarios of this class
        assertThat(runRelay()).filteredOn(o -> o.eventId().toString().equals(eventId))
                .extracting(Outcome::result).containsExactly(Result.SENT);
        awaitConsumed(List.of(eventId));
        env.clock.advance(Duration.ofSeconds(30));
        assertThat(rejudge(batch1).body().get("changed").asInt()).isEqualTo(1);
        refused(approve(OP_B, caseId, v), 409, "PROPOSAL_STALE");
        v = ok(reject(OP_B, caseId, v, "posted meanwhile; propose again"), "INVESTIGATING");
        v = ok(propose(OP_A, caseId, v, "INTERNAL_POSTING_COMPLETED", ref, "posted after inquiry"),
                "PENDING_APPROVAL");
        ok(approve(OP_B, caseId, v), "RESOLVED_CLOSED");

        report.step("A corrected file for the same day arrives: second batch, the same reference is MATCHED there");
        env.clock.advance(Duration.ofMinutes(5));
        env.simApi.generateSettlement(channel, day, null);
        long batch2 = importNew(channel, day);
        assertThat(typeOf(batch2, ref)).isEqualTo("MATCHED");

        report.step("GET /api/ops/trace/{merchant_reference}: every link of the chain in one answer");
        Resp trace = env.api.get(CLIENT, "/api/ops/trace/" + ref);
        assertThat(trace.status()).isEqualTo(200);
        JsonNode t = trace.body();
        report.observe("trace", trace.raw());
        assertThat(t.get("requests")).hasSize(1);
        assertThat(t.get("requests").get(0).get("status").asText()).isEqualTo("COMPLETED");
        assertThat(t.get("requests").get(0).has("response_body")).as("stored response body is not exposed").isFalse();
        JsonNode order = t.get("topupOrders").get(0);
        assertThat(order.get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(order.get("last_inquiry_result").isNull()).isFalse();
        assertThat(order.has("resend_count")).isTrue();
        assertThat(t.get("ledgerTransactions")).hasSize(1);
        assertThat(t.get("ledgerEntries")).hasSize(2);
        JsonNode event = t.get("outboxEvents").get(0);
        assertThat(event.get("event_id").asText()).isEqualTo(eventId);
        assertThat(event.get("status").asText()).isEqualTo("SENT");
        assertThat(event.get("attempts").asInt()).isEqualTo(1);
        assertThat(event.get("last_claimed_at").isNull()).isFalse();
        assertThat(event.has("payload")).as("raw payload is not exposed").isFalse();
        assertThat(t.get("consumedMessages")).hasSize(1);
        assertThat(t.get("consumedMessages").get(0).get("kafka_topic").asText()).isEqualTo(env.topic());
        assertThat(t.get("reconciliationJudgments")).hasSize(2);
        assertThat(t.get("reconciliationJudgments").findValuesAsText("batchId"))
                .contains(String.valueOf(batch1), String.valueOf(batch2));
        JsonNode first = t.get("reconciliationJudgments").get(0);
        assertThat(first.get("judgment").get("judgmentType").asText()).isEqualTo("MATCHED");
        assertThat(first.get("judgment").get("judgmentVersion").asLong()).isEqualTo(2);
        assertThat(first.get("history")).hasSize(1);
        assertThat(t.get("reconciliationCases")).hasSize(1);
        JsonNode traced = t.get("reconciliationCases").get(0);
        assertThat(traced.get("caseView").get("caseStatus").asText()).isEqualTo("RESOLVED_CLOSED");
        assertThat(traced.get("caseView").get("resolution").get("makerId").asText()).isEqualTo(OP_A);
        assertThat(traced.get("caseView").get("resolution").get("checkerId").asText()).isEqualTo(OP_B);
        List<String> caseActions = new ArrayList<>();
        traced.get("history").forEach(h -> caseActions.add(h.get("action").asText()));
        assertThat(caseActions).containsExactly("OPENED", "CLAIMED", "PROPOSAL_SUBMITTED", "SYSTEM_FACT_CHANGED",
                "REJECTED", "PROPOSAL_SUBMITTED", "APPROVED");
        assertThat(caseActions).isEqualTo(actions(caseId));

        report.step("The timeline lists the same facts in time order and has every stage");
        List<String> stages = new ArrayList<>();
        List<String> lines = new ArrayList<>();
        String previous = "";
        for (JsonNode n : t.get("timeline")) {
            stages.add(n.get("stage").asText());
            lines.add(n.get("at").asText() + "  " + n.get("stage").asText() + "  " + n.get("what").asText());
            assertThat(java.time.Instant.parse(n.get("at").asText()))
                    .isAfterOrEqualTo(previous.isEmpty() ? java.time.Instant.EPOCH : java.time.Instant.parse(previous));
            previous = n.get("at").asText();
        }
        report.observe("timeline", lines);
        assertThat(stages).contains("REQUEST", "ORDER", "INQUIRY", "CONFIRMATION", "POSTING", "OUTBOX_WRITTEN",
                "OUTBOX_ATTEMPT", "OUTBOX_SENT", "CONSUMED", "RECON_JUDGED", "RECON_REJUDGED", "CASE");
        assertThat(stages.stream().filter("CASE"::equals).count()).isEqualTo(7);
        assertThat(stages.stream().filter("RECON_JUDGED"::equals).count()).isEqualTo(2);
        assertThat(stages.indexOf("ORDER")).isLessThan(stages.indexOf("POSTING"));
        assertThat(stages.indexOf("POSTING")).isLessThan(stages.indexOf("OUTBOX_SENT"));
        assertThat(stages.indexOf("OUTBOX_SENT")).isLessThan(stages.indexOf("RECON_REJUDGED"));
        assertThat(stages.lastIndexOf("CASE")).isGreaterThan(stages.indexOf("RECON_REJUDGED"));
        assertThat(trace.raw()).doesNotContain("demo_app_pw", "demo_recon_pw", "demo_migrator_pw", "jdbc:");
    }

    @Test
    @Drill(milestone = "m6", scenario = "m6-04-kafka-broker-stopped-ledger-keeps-posting-then-recovers",
            title = "The real Kafka broker container is stopped: top-ups still post (order, entries, balance and "
                    + "outbox event in one transaction); the backlog and its age grow with the injected clock; "
                    + "after the broker is started again every event of the scenario is SENT and applied once",
            injectionPoint = "docker stop / docker start of the real Kafka broker container (Docker Engine API)")
    void kafkaOutage() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        assertOutbox(metrics("before the outage"), 0, 0, 0, 0, 0);
        assertThat(KafkaBroker.state()).isEqualTo("running");
        assertThat(KafkaBroker.connectError()).isNull();

        report.step("docker stop on the real Kafka broker container; the broker listener is gone");
        KafkaBroker.stop();
        boolean restarted = false;
        try {
            awaitTrue("broker container stopped", () -> "exited".equals(KafkaBroker.state()));
            awaitTrue("broker unreachable", () -> KafkaBroker.connectError() != null);
            Map<String, Object> down = new LinkedHashMap<>();
            down.put("container state (Docker engine)", KafkaBroker.state());
            down.put("TCP connect to " + io.topupledger.drills.support.DrillConfig.KAFKA_BOOTSTRAP,
                    KafkaBroker.connectError());
            down.put("topic metadata reachable", KafkaBroker.topicReady(env.topic()));
            report.observe("Kafka during the outage", down);
            assertThat(down.get("topic metadata reachable")).isEqualTo(false);

            report.step("While Kafka is down: three top-ups are created and confirmed by the simulated channel");
            long[] amounts = {1_500, 2_500, 4_000};
            List<String> refs = new ArrayList<>();
            for (long amount : amounts) {
                refs.add(confirmedTopup(wallet, amount));
            }

            report.step("PostgreSQL, read directly: orders SUCCEEDED, two balanced entries each, balance 8000, and "
                    + "one outbox event each - written by the same database transaction as the posting (same xmin)");
            List<Map<String, Object>> posted = report.query("what the outage did not stop",
                    """
                    SELECT o.merchant_reference, o.status AS order_status, o.amount,
                           (SELECT COUNT(*) FROM ledger_entry e WHERE e.business_id = o.merchant_reference) AS entries,
                           (SELECT SUM(CASE WHEN e.direction = 'DEBIT' THEN e.amount ELSE -e.amount END)
                              FROM ledger_entry e WHERE e.business_id = o.merchant_reference) AS debit_minus_credit,
                           x.event_id::text AS event_id, x.status AS outbox_status, x.attempts,
                           t.xmin::text AS posting_tx, x.xmin::text AS outbox_tx, o.xmin::text AS order_tx,
                           (SELECT COUNT(DISTINCT e.xmin::text) FROM ledger_entry e
                             WHERE e.business_id = o.merchant_reference AND e.xmin::text = t.xmin::text) AS entries_same_tx
                      FROM topup_order o
                      JOIN ledger_transaction t ON t.business_id = o.merchant_reference AND t.type = 'TOPUP'
                      JOIN outbox_event x ON x.business_id = o.merchant_reference
                     WHERE o.merchant_reference = ANY (?) ORDER BY o.id
                    """, (Object) refs.toArray(new String[0]));
            assertThat(posted).hasSize(3).allSatisfy(p -> {
                assertThat(p).containsEntry("order_status", "SUCCEEDED").containsEntry("entries", 2L)
                        .containsEntry("outbox_status", "PENDING").containsEntry("attempts", 0)
                        .containsEntry("entries_same_tx", 1L);
                assertThat(((Number) p.get("debit_minus_credit")).longValue()).isZero();
                assertThat(p.get("outbox_tx")).isEqualTo(p.get("posting_tx")).isEqualTo(p.get("order_tx"));
            });
            assertThat(env.db.row("SELECT balance, xmin::text AS tx FROM wallet WHERE account_id = ?", wallet))
                    .containsEntry("balance", 8_000L).containsEntry("tx", posted.get(2).get("posting_tx"));
            assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(8_000);
            List<String> eventIds = posted.stream().map(p -> (String) p.get("event_id")).toList();
            report.observe("event IDs of this scenario", eventIds);
            assertThat(eventIds).doesNotHaveDuplicates().hasSize(3);

            report.step("Backlog: 3 unsent, age 0. The clock moves 30 s: age 30");
            assertOutbox(metrics("outage, t+0"), 3, 0, 0, 3, 0);
            env.clock.advance(Duration.ofSeconds(30));
            assertOutbox(metrics("outage, t+30 s"), 3, 0, 0, 3, 30);

            report.step("Automatic attempt 1 against the stopped broker fails for all three (real send failures); "
                    + "while the relay is waiting for Kafka the events are CLAIMED");
            CompletableFuture<List<Outcome>> firstRun = CompletableFuture.supplyAsync(this::runRelay);
            awaitTrue("events claimed while the send is waiting",
                    () -> env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status = 'CLAIMED'") > 0);
            JsonNode during = metrics("outage, relay waiting for Kafka");
            assertThat(outbox(during, "outbox_claimed_count")).isPositive();
            assertThat(outbox(during, "outbox_unsent_total_count")).isEqualTo(3);
            assertThat(firstRun.get(60, TimeUnit.SECONDS)).hasSize(3)
                    .allSatisfy(o -> assertThat(o.result()).isEqualTo(Result.RETRY_SCHEDULED));
            assertOutbox(metrics("outage, after attempt 1"), 3, 0, 0, 3, 30);

            report.step("The clock moves 60 s (age 90); attempt 2 fails as well; the clock moves 120 s (age 210). "
                    + "Two of five automatic attempts are used: nothing is in the manual replay queue");
            env.clock.advance(Duration.ofSeconds(60));
            assertOutbox(metrics("outage, t+90 s"), 3, 0, 0, 3, 90);
            assertThat(runRelay()).hasSize(3).allSatisfy(o -> assertThat(o.result()).isEqualTo(Result.RETRY_SCHEDULED));
            env.clock.advance(Duration.ofSeconds(120));
            assertOutbox(metrics("outage, t+210 s"), 3, 0, 0, 3, 210);
            assertThat(events(refs)).allSatisfy(e -> {
                assertThat(e).containsEntry("status", "PENDING").containsEntry("attempts", 2);
                assertThat((String) e.get("last_error")).isNotBlank();
            });
            report.query("outbox rows during the outage", "SELECT event_id::text AS event_id, status, attempts, "
                    + "last_error FROM outbox_event WHERE event_id::text = ANY (?) ORDER BY id",
                    (Object) eventIds.toArray(new String[0]));
            assertThat(activityPerEvent(eventIds)).as("nothing consumed during the outage")
                    .allSatisfy(r -> assertThat(r).containsEntry("activity_lines", 0L));
            assertThat(env.api.balance(CLIENT, wallet)).as("the ledger did not wait for Kafka").isEqualTo(8_000);

            report.step("docker start on the same broker container; wait until the topic has leaders again");
            KafkaBroker.start();
            restarted = true;
            awaitBroker();
            report.observe("Kafka after the restart", Map.of("container state (Docker engine)", KafkaBroker.state(),
                    "topic metadata reachable", true));

            report.step("The relay's next automatic run (attempt 3) delivers all three; no operator replay");
            awaitTrue("all events of the scenario SENT", () -> {
                relay().runOnce();
                return events(refs).stream().allMatch(e -> "SENT".equals(e.get("status")));
            });
            List<Map<String, Object>> after = events(refs);
            report.observe("outbox rows after recovery", after);
            assertThat(after).hasSize(3).allSatisfy(e -> {
                assertThat(e).containsEntry("status", "SENT").containsEntry("replay_count", 0);
                assertThat(((Number) e.get("attempts")).intValue()).isBetween(3, 4);
                assertThat(eventIds).contains((String) e.get("event_id"));
            });

            report.step("By event ID: all SENT; pending, claimed, manual replay, unsent and oldest age are 0; "
                    + "each event ID has exactly one wallet activity line");
            assertOutbox(metrics("after recovery"), 0, 0, 0, 0, 0);
            awaitConsumed(eventIds);
            List<Map<String, Object>> applied = activityPerEvent(eventIds);
            report.observe("per event ID after recovery", applied);
            assertThat(applied).hasSize(3).allSatisfy(r -> assertThat(r).containsEntry("status", "SENT")
                    .containsEntry("activity_lines", 1L));
            assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE business_id = ANY (?)",
                    (Object) refs.toArray(new String[0]))).isEqualTo(3);
            assertThat(env.db.count("SELECT COALESCE(SUM(amount_delta), 0) FROM wallet_activity WHERE wallet_id = ?",
                    wallet)).isEqualTo(8_000);
            assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status <> 'SENT'")).isZero();
            assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(8_000);
        } finally {
            if (!restarted) {
                KafkaBroker.start();
                awaitBroker();
            }
        }
    }

    /** Waits (wall clock) for the restarted broker; a broker start takes longer than the usual 20 s poll. */
    private void awaitBroker() {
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
