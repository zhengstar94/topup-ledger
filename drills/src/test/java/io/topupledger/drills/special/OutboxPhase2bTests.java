package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.common.FaultPoints;
import io.topupledger.common.LedgerProperties;
import io.topupledger.common.SimulatedCrash;
import io.topupledger.common.Times;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import io.topupledger.outbox.OutboxEnvelope;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

/**
 * Lightweight Phase 2B correctness for healthy SENT bounded segmented write-back.
 * Uses an isolated PostgreSQL database and drops it afterward.
 */
@Tag("outbox-phase2b")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OutboxPhase2bTests {

    /** Fixed positive expected Surefire case count for CI hard checks. */
    static final int EXPECTED_EXECUTED = 8;

    private static final String CLIENT = "phase2b-client";
    private static final int BATCH_SIZE = 20;
    private static final int MAX_ATTEMPTS = 5;
    private static final int WRITEBACK_SIZE = 10;

    private static DrillEnv env;
    private static String databaseName;

    @BeforeAll
    static void start() {
        env = DrillEnv.start(Map.of(
                "ledger.kafka.enabled", true,
                "ledger.scheduling.enabled", false,
                "ledger.outbox.batch-size", BATCH_SIZE,
                "ledger.outbox.max-attempts", MAX_ATTEMPTS,
                "ledger.outbox.claim-ttl", "60s",
                "ledger.outbox.sent-writeback-batch-size", WRITEBACK_SIZE));
        databaseName = env.db.database();
        System.out.println("OUTBOX_PHASE2B_DB=" + databaseName);
        assertThat(EXPECTED_EXECUTED).isGreaterThan(0);
    }

    @AfterAll
    static void stop() {
        if (env != null) {
            env.close();
        }
        if (databaseName != null) {
            JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(
                    DrillConfig.jdbcUrl("postgres"), DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD));
            admin.execute("DROP DATABASE IF EXISTS " + databaseName + " WITH (FORCE)");
            System.out.println("OUTBOX_PHASE2B_DB_DROPPED=" + databaseName);
        }
    }

    @BeforeEach
    void cleanOutboxAndFaults() {
        env.faults().clear();
        env.clock.set(DrillEnv.START);
        env.db.owner().execute("DROP TRIGGER IF EXISTS phase2b_abort_sent ON outbox_event");
        env.db.owner().execute("DROP FUNCTION IF EXISTS phase2b_abort_on_second_segment()");
        env.db.owner().execute("DROP TABLE IF EXISTS phase2b_sent_fire");
        env.db.owner().update("DELETE FROM wallet_activity");
        env.db.owner().update("DELETE FROM consumed_event");
        env.db.owner().update("DELETE FROM outbox_event");
        // Restore default outbox sizing if a prior test restarted the app.
        var outbox = env.bean(LedgerProperties.class).outbox();
        if (outbox.sentWritebackBatchSize() != WRITEBACK_SIZE || outbox.batchSize() != BATCH_SIZE) {
            env.setAppProperty("ledger.outbox.sent-writeback-batch-size", WRITEBACK_SIZE);
            env.setAppProperty("ledger.outbox.batch-size", BATCH_SIZE);
            env.restartApp();
        }
    }

    @Test
    @Order(1)
    void healthySegmentedWritebackTailFlushIndependentSentAtAndClaimLost() throws Exception {
        Instant now = env.clock.instant();
        List<Long> ids = new ArrayList<>();
        List<UUID> expectedEventIds = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            long id = insertPending("SEG-" + i, 0, now.minusSeconds(1));
            ids.add(id);
            expectedEventIds.add(eventIdOf(id));
        }
        long firstId = ids.get(0);

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        ClockAdvancingClaimStealKafka wrapped = new ClockAdvancingClaimStealKafka(
                realKafka.getProducerFactory(), realKafka, firstId, 9);
        kafkaField.set(relay, wrapped);
        try {
            List<Outcome> outcomes = relay.runOnce();
            assertThat(outcomes).hasSize(12);
            assertThat(outcomes.get(0).result()).isEqualTo(Result.CLAIM_LOST);
            for (int i = 1; i < 12; i++) {
                assertThat(outcomes.get(i).result()).as("outcome[" + i + "]").isEqualTo(Result.SENT);
            }
            for (int i = 0; i < 12; i++) {
                assertThat(outcomes.get(i).eventId())
                        .as("outcomes[%d].eventId", i)
                        .isEqualTo(expectedEventIds.get(i));
            }
            assertThat(row(firstId).get("status")).isEqualTo("CLAIMED");
            assertThat(row(firstId).get("claim_token")).isEqualTo(wrapped.stolenToken);
            assertThat(wrapped.stolenToken).isNotNull();
            for (int i = 1; i < 12; i++) {
                assertThat(row(ids.get(i)).get("status")).as("id[" + i + "]").isEqualTo("SENT");
                assertThat(row(ids.get(i)).get("claim_token")).isNull();
            }
            Instant s1 = instantCol(ids.get(1), "sent_at");
            Instant s2 = instantCol(ids.get(2), "sent_at");
            Instant s9 = instantCol(ids.get(9), "sent_at");
            assertThat(s2).isAfter(s1);
            assertThat(s9).isAfter(s2);
            assertThat(instantCol(ids.get(10), "sent_at")).isAfter(s9);
            assertThat(instantCol(ids.get(11), "sent_at")).isAfter(instantCol(ids.get(10), "sent_at"));
        } finally {
            kafkaField.set(relay, realKafka);
        }
    }

    @Test
    @Order(2)
    void fallbackSizeOneAndRejectsIllegalConfig() throws Exception {
        assertThatThrownBy(() -> new LedgerProperties.Outbox(
                50, Duration.ofSeconds(60), 5, Duration.ofSeconds(1), Duration.ofSeconds(10), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sent-writeback-batch-size");
        assertThatThrownBy(() -> new LedgerProperties.Outbox(
                50, Duration.ofSeconds(60), 5, Duration.ofSeconds(1), Duration.ofSeconds(10), -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LedgerProperties.Outbox(
                50, Duration.ofSeconds(60), 5, Duration.ofSeconds(1), Duration.ofSeconds(10), 51))
                .isInstanceOf(IllegalArgumentException.class);

        env.setAppProperty("ledger.outbox.sent-writeback-batch-size", 1);
        env.restartApp();

        Instant now = env.clock.instant();
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(insertPending("IMM-" + i, 0, now.minusSeconds(1)));
        }
        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        ImmediateWritebackProbeKafka probe = new ImmediateWritebackProbeKafka(
                realKafka.getProducerFactory(), realKafka, ids);
        kafkaField.set(relay, probe);
        try {
            List<Outcome> outcomes = relay.runOnce();
            assertThat(outcomes).extracting(Outcome::result)
                    .containsExactly(Result.SENT, Result.SENT, Result.SENT);
            assertThat(probe.sawPreviousSentBeforeNextSend).isTrue();
            for (Long id : ids) {
                assertThat(row(id).get("status")).isEqualTo("SENT");
            }
        } finally {
            kafkaField.set(relay, realKafka);
        }
    }

    @Test
    @Order(3)
    void lastAttemptImmediateWritebackNotParkedAfterLaterCrash() {
        Instant now = env.clock.instant();
        long a = insertPending("LAST-A", 0, now.minusSeconds(1));
        long b = insertPending("LAST-B", 0, now.minusSeconds(1));
        // After claim, attempts become MAX_ATTEMPTS → last automatic attempt.
        long last = insertPending("LAST-C", MAX_ATTEMPTS - 1, now.minusSeconds(1));
        long crash = insertPending("LAST-D", 0, now.minusSeconds(1));

        OutboxRelay relay = env.bean(OutboxRelay.class);
        try {
            Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
            kafkaField.setAccessible(true);
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
            ArmCrashOnNthAckKafka wrapped = new ArmCrashOnNthAckKafka(
                    realKafka.getProducerFactory(), realKafka, env, 4);
            kafkaField.set(relay, wrapped);
            try {
                assertThatThrownBy(relay::runOnce).isInstanceOf(SimulatedCrash.class);
            } finally {
                kafkaField.set(relay, realKafka);
            }

            assertThat(row(a).get("status")).isEqualTo("SENT");
            assertThat(row(b).get("status")).isEqualTo("SENT");
            assertThat(row(last).get("status")).isEqualTo("SENT");
            assertThat(row(crash).get("status")).isEqualTo("CLAIMED");

            env.clock.advance(Duration.ofSeconds(61));
            // claim() via runOnce: LAST-D may be reclaimed; A/B/C must not become NEEDS_MANUAL_REPLAY
            env.faults().clear();
            relay.runOnce();
            assertThat(row(a).get("status")).isEqualTo("SENT");
            assertThat(row(b).get("status")).isEqualTo("SENT");
            assertThat(row(last).get("status")).isEqualTo("SENT");
            assertThat(row(a).get("status")).isNotEqualTo("NEEDS_MANUAL_REPLAY");
            assertThat(row(last).get("status")).isNotEqualTo("NEEDS_MANUAL_REPLAY");
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    @Order(4)
    void mixedSuccessThenSendFailureRetryAndExhausted() throws Exception {
        Instant now = env.clock.instant();
        // --- not exhausted ---
        List<Long> retryIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            retryIds.add(insertPending("MIX-R-" + i, 0, now.minusSeconds(1)));
        }
        long failRetry = insertPending("MIX-R-FAIL", 0, now.minusSeconds(1));
        insertPending("MIX-R-AFTER", 0, now.minusSeconds(1));

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        FailOnNthSendKafka failing = new FailOnNthSendKafka(
                realKafka.getProducerFactory(), realKafka, 4, false);
        kafkaField.set(relay, failing);
        try {
            List<Outcome> outcomes = relay.runOnce();
            assertThat(outcomes.get(0).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(1).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(2).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(3).result()).isEqualTo(Result.RETRY_SCHEDULED);
            for (Long id : retryIds) {
                assertThat(row(id).get("status")).isEqualTo("SENT");
            }
            assertThat(row(failRetry).get("status")).isEqualTo("PENDING");
            assertThat(row(failRetry).get("last_error")).asString().contains("phase2b controlled");
        } finally {
            kafkaField.set(relay, realKafka);
        }

        env.db.owner().update("DELETE FROM outbox_event");
        env.clock.set(DrillEnv.START);
        // --- exhausted ---
        List<Long> exhPrev = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            exhPrev.add(insertPending("MIX-E-" + i, 0, now.minusSeconds(1)));
        }
        long failExh = insertPending("MIX-E-FAIL", MAX_ATTEMPTS - 1, now.minusSeconds(1));
        failing = new FailOnNthSendKafka(realKafka.getProducerFactory(), realKafka, 3, false);
        kafkaField.set(relay, failing);
        try {
            List<Outcome> outcomes = relay.runOnce();
            assertThat(outcomes.get(0).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(1).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(2).result()).isEqualTo(Result.NEEDS_MANUAL_REPLAY);
            for (Long id : exhPrev) {
                assertThat(row(id).get("status")).isEqualTo("SENT");
            }
            assertThat(row(failExh).get("status")).isEqualTo("NEEDS_MANUAL_REPLAY");
        } finally {
            kafkaField.set(relay, realKafka);
        }
    }

    @Test
    @Order(5)
    void interruptWithNonEmptyBufferFlushesAndPreservesInterrupt() throws Exception {
        Instant now = env.clock.instant();
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            ids.add(insertPending("INT-" + i, 0, now.minusSeconds(1)));
        }
        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        InterruptOnNthSendKafka interrupting = new InterruptOnNthSendKafka(
                realKafka.getProducerFactory(), realKafka, 4);
        kafkaField.set(relay, interrupting);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<List<Outcome>> outcomesRef = new AtomicReference<>();
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        AtomicReference<Boolean> interruptedFlag = new AtomicReference<>();
        try {
            Future<?> future = pool.submit(() -> {
                try {
                    outcomesRef.set(relay.runOnce());
                    interruptedFlag.set(Thread.currentThread().isInterrupted());
                } catch (Throwable t) {
                    errorRef.set(t);
                    interruptedFlag.set(Thread.currentThread().isInterrupted());
                }
            });
            assertThat(interrupting.entered.await(20, TimeUnit.SECONDS)).isTrue();
            Thread blocked = interrupting.blockedThread;
            assertThat(blocked).isNotNull();
            blocked.interrupt();
            future.get(30, TimeUnit.SECONDS);
            assertThat(errorRef.get()).isNull();
            assertThat(interruptedFlag.get()).isTrue();
            List<Outcome> outcomes = outcomesRef.get();
            assertThat(outcomes).hasSize(4);
            assertThat(outcomes.get(0).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(1).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(2).result()).isEqualTo(Result.SENT);
            assertThat(outcomes.get(3).result()).isEqualTo(Result.RETRY_SCHEDULED);
            for (int i = 0; i < 3; i++) {
                assertThat(row(ids.get(i)).get("status")).as("flushed " + i).isEqualTo("SENT");
            }
            assertThat(row(ids.get(3)).get("status")).isEqualTo("PENDING");
        } finally {
            kafkaField.set(relay, realKafka);
            pool.shutdownNow();
        }

        // Verify early break on InterruptedException: when event #1 of a 3-event batch is interrupted,
        // remaining events stay CLAIMED without extra publish() calls or extra attempt decrements.
        env.db.owner().update("DELETE FROM outbox_event");
        Instant now2 = env.clock.instant();
        List<Long> batchIds = List.of(
                insertPending("INT-BREAK-0", 0, now2.minusSeconds(1)),
                insertPending("INT-BREAK-1", 0, now2.minusSeconds(1)),
                insertPending("INT-BREAK-2", 0, now2.minusSeconds(1)));
        InterruptOnNthSendKafka breakFirst = new InterruptOnNthSendKafka(
                realKafka.getProducerFactory(), realKafka, 1);
        kafkaField.set(relay, breakFirst);
        ExecutorService pool2 = Executors.newSingleThreadExecutor();
        AtomicReference<List<Outcome>> outcomes2Ref = new AtomicReference<>();
        AtomicReference<Throwable> error2Ref = new AtomicReference<>();
        AtomicReference<Boolean> interrupted2Flag = new AtomicReference<>();
        try {
            Future<?> future2 = pool2.submit(() -> {
                try {
                    outcomes2Ref.set(relay.runOnce());
                    interrupted2Flag.set(Thread.currentThread().isInterrupted());
                } catch (Throwable t) {
                    error2Ref.set(t);
                    interrupted2Flag.set(Thread.currentThread().isInterrupted());
                }
            });
            assertThat(breakFirst.entered.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(breakFirst.blockedThread).isNotNull();
            breakFirst.blockedThread.interrupt();
            future2.get(30, TimeUnit.SECONDS);
            assertThat(error2Ref.get()).isNull();
            assertThat(interrupted2Flag.get()).isTrue();
            assertThat(breakFirst.count.get()).as("publish must not be called for remaining events").isEqualTo(1);
            assertThat(outcomes2Ref.get()).hasSize(1);
            assertThat(outcomes2Ref.get().get(0).result()).isEqualTo(Result.RETRY_SCHEDULED);
            assertThat(row(batchIds.get(0)).get("status")).isEqualTo("PENDING");
            assertThat(((Number) row(batchIds.get(0)).get("attempts")).intValue()).isEqualTo(1);
            for (int i = 1; i < batchIds.size(); i++) {
                Map<String, Object> r = row(batchIds.get(i));
                assertThat(r.get("status")).as("untouched event " + i).isEqualTo("CLAIMED");
                assertThat(((Number) r.get("attempts")).intValue()).as("attempts " + i).isEqualTo(1);
            }
        } finally {
            kafkaField.set(relay, realKafka);
            pool2.shutdownNow();
        }
    }

    @Test
    @Order(6)
    void laterSegmentWritebackFailureKeepsEarlierCommittedSegment() throws Exception {
        env.setAppProperty("ledger.outbox.sent-writeback-batch-size", 3);
        env.setAppProperty("ledger.outbox.batch-size", 9);
        env.restartApp();

        Instant now = env.clock.instant();
        List<Long> ids = new ArrayList<>();
        List<UUID> eventIds = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            long id = insertPending("SEGFAIL-" + i, 0, now.minusSeconds(1));
            ids.add(id);
            eventIds.add(eventIdOf(id));
        }

        env.db.owner().execute("CREATE TABLE phase2b_sent_fire (id bigserial primary key)");
        env.db.owner().execute("""
                CREATE OR REPLACE FUNCTION phase2b_abort_on_second_segment() RETURNS trigger AS $$
                BEGIN
                  IF NEW.status = 'SENT' THEN
                    INSERT INTO phase2b_sent_fire DEFAULT VALUES;
                    IF (SELECT COUNT(*) FROM phase2b_sent_fire) > 3 THEN
                      RAISE EXCEPTION 'phase2b-test: abort second segment writeback';
                    END IF;
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql SECURITY DEFINER
                """);
        env.db.owner().execute("""
                CREATE TRIGGER phase2b_abort_sent
                  AFTER UPDATE OF status ON outbox_event
                  FOR EACH ROW
                  WHEN (NEW.status = 'SENT')
                  EXECUTE FUNCTION phase2b_abort_on_second_segment()
                """);

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        CountingSendKafka counting = new CountingSendKafka(realKafka.getProducerFactory(), realKafka);
        kafkaField.set(relay, counting);
        try {
            assertThatThrownBy(relay::runOnce)
                    .isInstanceOf(Exception.class)
                    .hasStackTraceContaining("phase2b-test: abort second segment writeback");
        } finally {
            kafkaField.set(relay, realKafka);
        }

        assertThat(counting.sentEventIds).hasSize(6);
        assertThat(counting.sentEventIds).containsExactlyElementsOf(eventIds.subList(0, 6));
        for (int i = 6; i < 9; i++) {
            UUID eid = eventIds.get(i);
            long sends = counting.sentEventIds.stream().filter(eid::equals).count();
            assertThat(sends).as("send count for event %s (index %d)", eid, i).isZero();
        }

        for (int i = 0; i < 3; i++) {
            assertThat(row(ids.get(i)).get("status")).as("segment1 " + i).isEqualTo("SENT");
        }
        for (int i = 3; i < 6; i++) {
            assertThat(row(ids.get(i)).get("status")).as("segment2 rolled back " + i).isEqualTo("CLAIMED");
        }
        for (int i = 6; i < 9; i++) {
            assertThat(row(ids.get(i)).get("status")).as("unsent " + i).isEqualTo("CLAIMED");
        }
        for (int i = 3; i < 9; i++) {
            assertThat(row(ids.get(i)).get("last_error")).isNull();
            assertThat(row(ids.get(i)).get("status")).isNotEqualTo("PENDING");
            assertThat(row(ids.get(i)).get("status")).isNotEqualTo("NEEDS_MANUAL_REPLAY");
        }
    }

    @Test
    @Order(7)
    void midBatchSimulatedCrashNoFinallyRewriteAndRedeliveryIdempotent() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        List<String> refs = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String channel = env.newChannel();
            var created = env.api.topup(CLIENT, "key-" + UUID.randomUUID(), wallet, 1_000, channel);
            assertThat(created.status()).isEqualTo(201);
            String ref = created.body().get("merchantReference").asText();
            env.simApi.complete(channel, ref, "SUCCEEDED", null);
            assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
            refs.add(ref);
        }

        List<Map<String, Object>> pending = env.db.owner().queryForList("""
                SELECT id, event_id, business_id FROM outbox_event
                 WHERE wallet_id = ? AND event_type = 'TOPUP_SUCCEEDED' AND status = 'PENDING'
                 ORDER BY id
                """, wallet);
        assertThat(pending).hasSize(3);
        List<Long> orderedIds = pending.stream().map(r -> ((Number) r.get("id")).longValue()).toList();
        List<UUID> orderedEventIds = pending.stream().map(r -> (UUID) r.get("event_id")).toList();
        for (int i = 0; i < 3; i++) {
            assertThat(pending.get(i).get("business_id")).isEqualTo(refs.get(i));
        }

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        ArmCrashOnNthAckKafka wrapped = new ArmCrashOnNthAckKafka(
                realKafka.getProducerFactory(), realKafka, env, 3);
        kafkaField.set(relay, wrapped);
        try {
            assertThatThrownBy(relay::runOnce).isInstanceOf(SimulatedCrash.class);
        } finally {
            kafkaField.set(relay, realKafka);
        }

        for (Long id : orderedIds) {
            assertThat(row(id).get("status")).as("id=" + id).isEqualTo("CLAIMED");
        }

        env.faults().clear();
        env.clock.advance(Duration.ofSeconds(61));
        for (int i = 0; i < 8; i++) {
            if (relay.runOnce().isEmpty()) {
                break;
            }
        }
        for (Long id : orderedIds) {
            assertThat(row(id).get("status")).as("after redelivery id=" + id).isEqualTo("SENT");
        }

        for (UUID eventId : orderedEventIds) {
            awaitTrue("delivery_count>=2 for " + eventId, () -> deliveryCount(eventId) >= 2);
            assertThat(deliveryCount(eventId)).isGreaterThanOrEqualTo(2);
            assertThat(env.db.count(
                    "SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?", eventId)).isEqualTo(1);
        }
        assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE wallet_id = ?", wallet))
                .isEqualTo(3);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(3_000);
    }

    @Test
    @Order(8)
    void interruptThenDbFailurePreservesInterruptAndStops() throws Exception {
        Instant now = env.clock.instant();
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            ids.add(insertPending("INTDB-" + i, 0, now.minusSeconds(1)));
        }
        env.db.owner().execute(
                """
                CREATE OR REPLACE FUNCTION phase2b_abort_on_second_segment() RETURNS trigger AS $$
                BEGIN
                  IF NEW.status = 'SENT' THEN
                    RAISE EXCEPTION 'phase2b-test: abort flush while interrupted';
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql SECURITY DEFINER
                """);
        env.db.owner().execute(
                """
                CREATE TRIGGER phase2b_abort_sent
                  AFTER UPDATE OF status ON outbox_event
                  FOR EACH ROW
                  WHEN (NEW.status = 'SENT')
                  EXECUTE FUNCTION phase2b_abort_on_second_segment()
                """);

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        InterruptOnNthSendKafka interrupting = new InterruptOnNthSendKafka(
                realKafka.getProducerFactory(), realKafka, 4);
        kafkaField.set(relay, interrupting);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        AtomicReference<Boolean> interruptedFlag = new AtomicReference<>();
        try {
            Future<?> future = pool.submit(() -> {
                try {
                    relay.runOnce();
                } catch (Throwable t) {
                    errorRef.set(t);
                    interruptedFlag.set(Thread.currentThread().isInterrupted());
                }
            });
            assertThat(interrupting.entered.await(20, TimeUnit.SECONDS)).isTrue();
            interrupting.blockedThread.interrupt();
            future.get(30, TimeUnit.SECONDS);
            assertThat(errorRef.get()).isNotNull();
            assertThat(errorRef.get()).hasStackTraceContaining("phase2b-test: abort flush while interrupted");
            assertThat(interruptedFlag.get()).isTrue();
            // No event should have been failure-written as Kafka failure; buffer flush aborted.
            for (Long id : ids) {
                assertThat(row(id).get("status")).isEqualTo("CLAIMED");
                assertThat(row(id).get("last_error")).isNull();
            }
        } finally {
            kafkaField.set(relay, realKafka);
            pool.shutdownNow();
        }
    }

    private static OutboxRelay newBatchSizeOneStealer(KafkaTemplate<String, String> kafka) {
        LedgerProperties base = env.bean(LedgerProperties.class);
        LedgerProperties.Outbox small = new LedgerProperties.Outbox(
                1, Duration.ofSeconds(60), MAX_ATTEMPTS, base.outbox().backoffBase(),
                base.outbox().sendTimeout(), 1);
        LedgerProperties props = new LedgerProperties(
                base.currency(), base.callbackUrl(), base.callbackSignature(), base.opsAuth(), base.channel(),
                base.idempotency(), base.topup(), base.scheduling(), base.kafka(), small, base.faultInjection());
        return new OutboxRelay(
                env.bean(JdbcTemplate.class), kafka, env.clock, env.faults(), props,
                env.bean(PlatformTransactionManager.class));
    }

    private static void awaitTrue(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("Timed out waiting for: " + what);
    }

    private static long deliveryCount(UUID eventId) {
        Long n = env.db.owner().queryForObject(
                """
                SELECT COALESCE((SELECT delivery_count FROM consumed_event WHERE event_id = ?), 0)
                """,
                Long.class, eventId);
        return n == null ? 0L : n;
    }

    private UUID eventIdOf(long id) {
        return (UUID) env.db.row("SELECT event_id FROM outbox_event WHERE id = ?", id).get("event_id");
    }

    private long insertPending(String businessId, int attempts, Instant nextAttemptAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    claim_token, claim_expires_at, attempts, next_attempt_at, created_at)
                VALUES (?, 'PHASE2B_TEST', ?, 1, '{}', 'PENDING', NULL, NULL, ?, ?, ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, attempts, Times.odt(nextAttemptAt), Times.odt(env.clock.instant()));
    }

    private Map<String, Object> row(long id) {
        return env.db.row(
                "SELECT id, status, attempts, claim_token, claim_expires_at, last_error, last_claimed_at, "
                        + "business_id, sent_at FROM outbox_event WHERE id = ?",
                id);
    }

    private Instant instantCol(long id, String column) {
        return env.db.owner().query(
                "SELECT " + column + " FROM outbox_event WHERE id = ?",
                (rs, i) -> Times.instant(rs, column),
                id).get(0);
    }

    /** Advances the clock after each ACK; after nth send, expires leases and steals via claim(). */
    static final class ClockAdvancingClaimStealKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        private final long stealId;
        private final int stealAfterCount;
        private final AtomicInteger count = new AtomicInteger();
        UUID stolenToken;

        ClockAdvancingClaimStealKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real,
                                      long stealId, int stealAfterCount) {
            super(pf);
            this.real = real;
            this.stealId = stealId;
            this.stealAfterCount = stealAfterCount;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            CompletableFuture<SendResult<String, String>> done = new CompletableFuture<>();
            try {
                SendResult<String, String> result = real.send(record).get(30, TimeUnit.SECONDS);
                int n = count.incrementAndGet();
                DrillEnv clockEnv = OutboxPhase2bTests.env;
                clockEnv.clock.advance(Duration.ofSeconds(1));
                if (n == stealAfterCount) {
                    clockEnv.clock.advance(Duration.ofSeconds(61));
                    OutboxRelay stealer = newBatchSizeOneStealer(real);
                    Method claim = OutboxRelay.class.getDeclaredMethod("claim");
                    claim.setAccessible(true);
                    @SuppressWarnings("unchecked")
                    List<?> taken = (List<?>) claim.invoke(stealer);
                    if (taken.size() != 1) {
                        throw new IllegalStateException(
                                "expected stealer claim size 1, got " + taken.size());
                    }
                    Map<String, Object> stolen = OutboxPhase2bTests.env.db.row(
                            "SELECT id, status, claim_token FROM outbox_event WHERE id = ?", stealId);
                    if (!"CLAIMED".equals(stolen.get("status")) || stolen.get("claim_token") == null) {
                        throw new IllegalStateException("steal target not CLAIMED with new token: " + stolen);
                    }
                    stolenToken = (UUID) stolen.get("claim_token");
                }
                done.complete(result);
            } catch (Exception e) {
                done.completeExceptionally(e);
            }
            return done;
        }
    }

    /** Records event IDs of every Kafka send() for send-count assertions. */
    static final class CountingSendKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        final List<UUID> sentEventIds = new ArrayList<>();

        CountingSendKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real) {
            super(pf);
            this.real = real;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            Header header = record.headers().lastHeader(OutboxEnvelope.HEADER_EVENT_ID);
            if (header == null) {
                throw new IllegalStateException("missing event_id header on kafka send");
            }
            sentEventIds.add(UUID.fromString(new String(header.value(), StandardCharsets.UTF_8)));
            return real.send(record);
        }
    }

    /** Verifies size=1 writes SENT before the next send starts. */
    static final class ImmediateWritebackProbeKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        private final List<Long> ids;
        private final AtomicInteger count = new AtomicInteger();
        boolean sawPreviousSentBeforeNextSend;

        ImmediateWritebackProbeKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real,
                                     List<Long> ids) {
            super(pf);
            this.real = real;
            this.ids = ids;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            int n = count.getAndIncrement();
            if (n > 0) {
                Map<String, Object> prev = OutboxPhase2bTests.env.db.row(
                        "SELECT status FROM outbox_event WHERE id = ?", ids.get(n - 1));
                if ("SENT".equals(prev.get("status"))) {
                    sawPreviousSentBeforeNextSend = true;
                }
            }
            return real.send(record);
        }
    }

    /** Arms a one-shot SimulatedCrash at the ACK fault point just before the nth send returns. */
    static final class ArmCrashOnNthAckKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        private final DrillEnv drillEnv;
        private final int armBeforeOrdinal;
        private final AtomicInteger count = new AtomicInteger();

        ArmCrashOnNthAckKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real,
                              DrillEnv drillEnv, int armBeforeOrdinal) {
            super(pf);
            this.real = real;
            this.drillEnv = drillEnv;
            this.armBeforeOrdinal = armBeforeOrdinal;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            CompletableFuture<SendResult<String, String>> done = new CompletableFuture<>();
            try {
                SendResult<String, String> result = real.send(record).get(30, TimeUnit.SECONDS);
                int n = count.incrementAndGet();
                if (n == armBeforeOrdinal) {
                    drillEnv.faults().armCrash(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT, 1);
                }
                done.complete(result);
            } catch (Exception e) {
                done.completeExceptionally(e);
            }
            return done;
        }
    }

    static final class FailOnNthSendKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        private final int failOrdinal;
        private final AtomicInteger count = new AtomicInteger();

        FailOnNthSendKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real,
                           int failOrdinal, boolean unused) {
            super(pf);
            this.real = real;
            this.failOrdinal = failOrdinal;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            int n = count.incrementAndGet();
            if (n == failOrdinal) {
                CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
                failed.completeExceptionally(new IllegalStateException("phase2b controlled kafka send failure"));
                return failed;
            }
            return real.send(record);
        }
    }

    static final class InterruptOnNthSendKafka extends KafkaTemplate<String, String> {
        private final KafkaTemplate<String, String> real;
        private final int interruptOrdinal;
        private final AtomicInteger count = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1);
        volatile Thread blockedThread;

        InterruptOnNthSendKafka(ProducerFactory<String, String> pf, KafkaTemplate<String, String> real,
                                int interruptOrdinal) {
            super(pf);
            this.real = real;
            this.interruptOrdinal = interruptOrdinal;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            int n = count.incrementAndGet();
            if (n == interruptOrdinal) {
                blockedThread = Thread.currentThread();
                entered.countDown();
                return new CompletableFuture<>(); // never completes; get() waits until interrupt
            }
            return real.send(record);
        }
    }
}
