package io.topupledger.drills.m3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.common.FaultPoints;
import io.topupledger.common.SimulatedCrash;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m3")
class M3OutboxDrills extends M3Base {

    @Test
    @Drill(milestone = "m3", scenario = "m3-01-committed-but-not-published",
            title = "Entries committed, process dies before the event is published: after recovery the event is sent and applied once",
            injectionPoint = "process stop after commit; " + FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH + " (CRASH)")
    void committedButNotPublished() {
        long wallet = env.api.createWallet(CLIENT);

        report.step("Top-up succeeds: order, entries, balance and outbox event commit together. Then the "
                + "application stops before any relay run");
        FundedTopup t1 = fund(wallet, 1_000);
        assertThat(event(t1.ref())).containsEntry("status", "PENDING").containsEntry("attempts", 0);
        assertThat(consumed(t1.ref())).containsEntry("activity_lines", 0L);
        restartApp();

        report.step("After the restart the relay finds the PENDING event and sends it");
        assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.SENT);
        awaitDeliveries(t1.ref(), 1);

        report.step("Second top-up; arm CRASH at '" + FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH
                + "': the claim is committed, nothing reaches Kafka");
        FundedTopup t2 = fund(wallet, 500);
        env.faults().armCrash(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH, 1);
        assertThatThrownBy(() -> relay().runOnce()).isInstanceOf(SimulatedCrash.class);
        assertThat(event(t2.ref())).containsEntry("status", "CLAIMED").containsEntry("attempts", 1);
        restartApp();

        report.step("The claim has not expired yet: a relay run right after the restart leaves the event alone");
        assertThat(runRelay()).isEmpty();
        assertThat(consumed(t2.ref())).containsEntry("activity_lines", 0L).containsEntry("deliveries", 0L);

        report.step("Injected clock +61s (claim TTL 60s): the event is re-claimed with a new token and sent");
        env.clock.advance(PAST_CLAIM_TTL);
        List<Outcome> outcomes = runRelay();
        assertThat(outcomes).extracting(Outcome::result).containsExactly(Result.SENT);
        assertThat(outcomes.get(0).attempt()).isEqualTo(2);
        awaitDeliveries(t2.ref(), 1);

        for (FundedTopup t : List.of(t1, t2)) {
            assertThat(event(t.ref())).containsEntry("status", "SENT");
            assertThat(consumed(t.ref())).containsEntry("activity_lines", 1L).containsEntry("deliveries", 1L);
        }
        report.query("outbox events", "SELECT business_id, status, attempts FROM outbox_event WHERE wallet_id = ? "
                + "ORDER BY id", wallet);
        report.query("wallet activity", "SELECT event_type, amount_delta FROM wallet_activity WHERE wallet_id = ? "
                + "ORDER BY event_seq", wallet);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(1_500);
    }

    @Test
    @Drill(milestone = "m3", scenario = "m3-02-kafka-acked-sent-not-written",
            title = "Kafka has the record, the process dies before SENT is written: resent after claim expiry, delivered twice, applied once",
            injectionPoint = FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT + " (CRASH)")
    void kafkaAckedSentNotWritten() {
        long wallet = env.api.createWallet(CLIENT);
        FundedTopup t = fund(wallet, 2_000);

        report.step("Arm CRASH at '" + FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT + "' and run the relay");
        env.faults().armCrash(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT, 1);
        assertThatThrownBy(() -> relay().runOnce()).isInstanceOf(SimulatedCrash.class);

        report.step("Kafka did receive the record: the consumer applies it, while the outbox row is still CLAIMED");
        awaitDeliveries(t.ref(), 1);
        assertThat(event(t.ref())).containsEntry("status", "CLAIMED").containsEntry("attempts", 1);
        assertThat(consumed(t.ref())).containsEntry("activity_lines", 1L);
        restartApp();

        report.step("Injected clock +61s: the claim expired, the relay sends the same event again");
        env.clock.advance(PAST_CLAIM_TTL);
        assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.SENT);
        awaitDeliveries(t.ref(), 2);

        report.step("Two deliveries reached the consumer; the business effect exists once");
        assertThat(event(t.ref())).containsEntry("status", "SENT").containsEntry("attempts", 2);
        assertThat(consumed(t.ref())).containsEntry("activity_lines", 1L).containsEntry("deliveries", 2L);
        report.query("de-duplication record", "SELECT c.delivery_count FROM consumed_event c JOIN outbox_event o "
                + "ON o.event_id = c.event_id WHERE o.business_id = ?", t.ref());
        report.query("wallet activity", "SELECT event_type, amount_delta FROM wallet_activity WHERE wallet_id = ?",
                wallet);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(2_000);
    }

    @Test
    @Drill(milestone = "m3", scenario = "m3-03-concurrent-takeover-rejects-stale-writeback",
            title = "Worker A's claim expires and worker B takes over: A's late SENT write-back is rejected and cannot overwrite B's state",
            injectionPoint = FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT + " (BLOCK, worker A); "
                    + FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH + " (BLOCK, worker B)")
    void concurrentTakeover() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        FundedTopup t = fund(wallet, 3_000);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        report.step("Worker A claims the event, sends it to Kafka and is held right before writing SENT");
        env.faults().armBlock(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
        Future<List<Outcome>> workerA = pool.submit(() -> relay().runOnce());
        assertThat(env.faults().awaitReached(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT, 20_000)).isTrue();
        Object tokenA = event(t.ref()).get("claim_token");
        assertThat(tokenA).isNotNull();

        report.step("Injected clock +61s: A's claim has expired. Worker B claims the event with a new token and "
                + "is held before publishing");
        env.clock.advance(PAST_CLAIM_TTL);
        env.faults().armBlock(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH);
        Future<List<Outcome>> workerB = pool.submit(() -> relay().runOnce());
        assertThat(env.faults().awaitReached(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH, 20_000)).isTrue();
        Map<String, Object> underB = event(t.ref());
        report.observe("row while B holds the claim", String.valueOf(underB));
        Object tokenB = underB.get("claim_token");
        assertThat(tokenB).isNotNull().isNotEqualTo(tokenA);
        assertThat(underB).containsEntry("status", "CLAIMED").containsEntry("attempts", 2);

        report.step("Release worker A: its SENT write-back is conditional on (id, A's token) and updates 0 rows");
        env.faults().release(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
        List<Outcome> a = workerA.get(30, TimeUnit.SECONDS);
        report.observe("worker A outcome", a.get(0).result() + " (" + a.get(0).detail() + ")");
        assertThat(a).extracting(Outcome::result).containsExactly(Result.CLAIM_LOST);
        Map<String, Object> afterA = event(t.ref());
        assertThat(afterA).containsEntry("status", "CLAIMED").containsEntry("claim_token", tokenB)
                .containsEntry("claim_expires_at", underB.get("claim_expires_at"));

        report.step("Release worker B: it sends the event and its write-back, with the current token, is accepted");
        env.faults().release(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH);
        List<Outcome> b = workerB.get(30, TimeUnit.SECONDS);
        pool.shutdown();
        assertThat(b).extracting(Outcome::result).containsExactly(Result.SENT);
        awaitDeliveries(t.ref(), 2);

        assertThat(event(t.ref())).containsEntry("status", "SENT");
        assertThat(consumed(t.ref())).containsEntry("activity_lines", 1L).containsEntry("deliveries", 2L);
        report.query("final outbox row", "SELECT status, attempts, claim_token, sent_at FROM outbox_event "
                + "WHERE business_id = ?", t.ref());
    }

    @Test
    @Drill(milestone = "m3", scenario = "m3-04-five-failures-then-manual-replay",
            title = "Kafka unreachable: 5 automatic attempts with backoff, then NEEDS_MANUAL_REPLAY; an operator replay takes effect once",
            injectionPoint = "real send failures (broker address unreachable); "
                    + FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT + " (CRASH, on the replayed send)")
    void fiveFailuresThenManualReplay() {
        report.step("Restart the application with a Kafka address nothing listens on (real send failures)");
        env.setAppProperty("spring.kafka.bootstrap-servers", "127.0.0.1:1");
        env.setAppProperty("spring.kafka.producer.properties.max.block.ms", 300);
        env.setAppProperty("ledger.kafka.enabled", false);
        restartApp();
        try {
            long wallet = env.api.createWallet(CLIENT);
            FundedTopup t = fund(wallet, 4_000);
            String eventId = String.valueOf(event(t.ref()).get("event_id"));

            report.step("Attempts 1-4 fail; before each next attempt the injected clock moves by the backoff "
                    + "(1s, 2s, 4s, 8s). A run before the backoff has passed claims nothing");
            long[] backoffSeconds = {1, 2, 4, 8};
            for (int attempt = 1; attempt <= 4; attempt++) {
                List<Outcome> out = runRelay();
                assertThat(out).extracting(Outcome::result).containsExactly(Result.RETRY_SCHEDULED);
                assertThat(out.get(0).attempt()).isEqualTo(attempt);
                assertThat(event(t.ref())).containsEntry("status", "PENDING").containsEntry("attempts", attempt);
                env.clock.advance(Duration.ofSeconds(backoffSeconds[attempt - 1]).minusMillis(1));
                assertThat(relay().runOnce()).as("run before backoff elapsed").isEmpty();
                env.clock.advance(Duration.ofMillis(1));
            }

            report.step("Attempt 5 fails -> NEEDS_MANUAL_REPLAY. Later runs do not touch it any more");
            assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.NEEDS_MANUAL_REPLAY);
            env.clock.advance(Duration.ofHours(1));
            assertThat(runRelay()).isEmpty();
            assertThat(event(t.ref())).containsEntry("status", "NEEDS_MANUAL_REPLAY").containsEntry("attempts", 5);
            report.query("outbox row after 5 failures", "SELECT status, attempts, last_error FROM outbox_event "
                    + "WHERE business_id = ?", t.ref());

            report.step("The event is listed by GET /api/ops/outbox?status=NEEDS_MANUAL_REPLAY");
            Resp queue = env.api.get(CLIENT, "/api/ops/outbox?status=NEEDS_MANUAL_REPLAY");
            assertThat(queue.status()).isEqualTo(200);
            assertThat(queue.body().findValuesAsText("eventId")).contains(eventId);
            assertThat(consumed(t.ref())).containsEntry("activity_lines", 0L);

            report.step("Kafka is reachable again (restart with the real address). Nothing is sent automatically");
            env.setAppProperty("spring.kafka.bootstrap-servers",
                    io.topupledger.drills.support.DrillConfig.KAFKA_BOOTSTRAP);
            env.setAppProperty("spring.kafka.producer.properties.max.block.ms", 5000);
            env.setAppProperty("ledger.kafka.enabled", true);
            restartApp();
            assertThat(runRelay()).isEmpty();

            report.step("Operator replays the event: POST /api/ops/outbox/{eventId}/replay -> PENDING, attempts 0");
            Resp replay = env.api.post(CLIENT, null, "/api/ops/outbox/" + eventId + "/replay", null);
            assertThat(replay.status()).isEqualTo(200);
            assertThat(replay.body().get("status").asText()).isEqualTo("PENDING");
            assertThat(replay.body().get("replayCount").asInt()).isEqualTo(1);

            report.step("The replayed send reaches Kafka but the worker crashes before writing SENT; after the "
                    + "claim expires it is sent again");
            env.faults().armCrash(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT, 1);
            assertThatThrownBy(() -> relay().runOnce()).isInstanceOf(SimulatedCrash.class);
            env.clock.advance(PAST_CLAIM_TTL);
            assertThat(runRelay()).extracting(Outcome::result).containsExactly(Result.SENT);
            awaitDeliveries(t.ref(), 2);

            report.step("A second replay is refused: 409 EVENT_NOT_REPLAYABLE");
            Resp again = env.api.post(CLIENT, null, "/api/ops/outbox/" + eventId + "/replay", null);
            assertThat(again.status()).isEqualTo(409);
            assertThat(again.code()).isEqualTo("EVENT_NOT_REPLAYABLE");

            assertThat(event(t.ref())).containsEntry("status", "SENT").containsEntry("replay_count", 1);
            assertThat(consumed(t.ref())).containsEntry("activity_lines", 1L).containsEntry("deliveries", 2L);
            report.query("wallet activity", "SELECT event_type, amount_delta FROM wallet_activity "
                    + "WHERE wallet_id = ?", wallet);
            assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(4_000);
        } finally {
            env.setAppProperty("spring.kafka.bootstrap-servers",
                    io.topupledger.drills.support.DrillConfig.KAFKA_BOOTSTRAP);
            env.setAppProperty("spring.kafka.producer.properties.max.block.ms", 5000);
            env.setAppProperty("ledger.kafka.enabled", true);
        }
    }
}
