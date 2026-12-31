package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.common.FaultPoints;
import io.topupledger.common.Times;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Lightweight Phase 2A correctness for set-based {@code OutboxRelay.claim()}.
 * Uses a fresh isolated PostgreSQL database; drops it afterward. Does not loosen app-role
 * privileges and does not embed heavy load tests.
 */
@Tag("outbox-phase2a")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OutboxPhase2aTests {

    /** Fixed positive expected Surefire case count for CI hard checks. */
    static final int EXPECTED_EXECUTED = 8;

    private static final String CLIENT = "phase2a-client";
    private static final int BATCH_SIZE = 5;
    private static final int MAX_ATTEMPTS = 5;

    private static DrillEnv env;
    private static String databaseName;
    private static Method claimMethod;

    @BeforeAll
    static void start() throws Exception {
        env = DrillEnv.start(Map.of(
                "ledger.kafka.enabled", true,
                "ledger.scheduling.enabled", false,
                "ledger.outbox.batch-size", BATCH_SIZE,
                "ledger.outbox.max-attempts", MAX_ATTEMPTS,
                "ledger.outbox.claim-ttl", "60s"));
        databaseName = env.db.database();
        System.out.println("OUTBOX_PHASE2A_DB=" + databaseName);
        claimMethod = OutboxRelay.class.getDeclaredMethod("claim");
        claimMethod.setAccessible(true);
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
            System.out.println("OUTBOX_PHASE2A_DB_DROPPED=" + databaseName);
        }
    }

    @BeforeEach
    void cleanOutboxAndFaults() {
        env.faults().clear();
        env.clock.set(DrillEnv.START);
        env.db.owner().execute("DROP TRIGGER IF EXISTS phase2a_abort_claim ON outbox_event");
        env.db.owner().execute("DROP FUNCTION IF EXISTS phase2a_abort_on_set_claim()");
        env.db.owner().update("DELETE FROM wallet_activity");
        env.db.owner().update("DELETE FROM consumed_event");
        env.db.owner().update("DELETE FROM outbox_event");
    }

    @Test
    @Order(1)
    void emptyBatchReturnsNothing() throws Exception {
        List<?> claimed = invokeClaim();
        assertThat(claimed).isEmpty();
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event")).isZero();
    }

    @Test
    @Order(2)
    void allExhaustedBatchParksWithoutRefill() throws Exception {
        Instant now = env.clock.instant();
        for (int i = 0; i < BATCH_SIZE; i++) {
            insertClaimed("EXH-" + i, MAX_ATTEMPTS, now.minusSeconds(10));
        }
        long beyondId = insertPending("BEYOND-EXH", 0, now.minusSeconds(1));

        List<?> claimed = invokeClaim();
        assertThat(claimed).isEmpty();

        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status = 'NEEDS_MANUAL_REPLAY'"))
                .isEqualTo(BATCH_SIZE);
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM outbox_event WHERE last_error = "
                        + "'claim expired after the last automatic attempt'"))
                .isEqualTo(BATCH_SIZE);
        Map<String, Object> beyond = row(beyondId);
        assertThat(beyond.get("status")).isEqualTo("PENDING");
        assertThat(((Number) beyond.get("attempts")).intValue()).isEqualTo(0);
        assertThat(beyond.get("claim_token")).isNull();

    }

    @Test
    @Order(3)
    void mixedBatchParksExhaustedClaimsRemainingInIdOrderWithoutRefill() throws Exception {
        Instant now = env.clock.instant();
        // Lower ids that must be excluded by predicate, not by LIMIT: not-yet-due PENDING and unexpired CLAIMED.
        long futurePendingId = insertPending("MIX-FUTURE", 0, now.plusSeconds(3600));
        long unexpiredClaimedId = insertClaimed("MIX-UNEXPIRED", 1, now.plusSeconds(3600));
        Map<String, Object> beforeFuture = fullRow(futurePendingId);
        Map<String, Object> beforeUnexpired = fullRow(unexpiredClaimedId);
        // LIMIT candidates first (lower ids), then a due row beyond LIMIT (higher id).
        long pendingId = insertPending("MIX-PEND", 0, now.minusSeconds(1));
        long retryableId = insertClaimed("MIX-RETRY", 2, now.minusSeconds(30));
        long exhaustedId = insertClaimed("MIX-EXH", MAX_ATTEMPTS, now.minusSeconds(30));
        long pending2Id = insertPending("MIX-PEND2", 0, now.minusSeconds(1));
        long retryable2Id = insertClaimed("MIX-RETRY2", 1, now.minusSeconds(30));
        long beyondId = insertPending("MIX-BEYOND", 0, now.minusSeconds(1));

        Instant claimNow = env.clock.instant();
        List<?> claimed = invokeClaim();
        assertThat(claimed).hasSize(4);

        List<Long> claimedIds = claimed.stream().map(OutboxPhase2aTests::claimedId).toList();
        assertThat(claimedIds).containsExactly(pendingId, retryableId, pending2Id, retryable2Id);

        Set<UUID> tokens = new HashSet<>();
        for (Object c : claimed) {
            UUID token = claimedToken(c);
            assertThat(token).isNotNull();
            assertThat(tokens.add(token)).as("independent claim_token").isTrue();
            assertThat(claimedAttempt(c)).isGreaterThan(0);
            Object stored = row(claimedId(c)).get("claim_token");
            assertThat(stored).as("stored claim_token id=" + claimedId(c)).isInstanceOf(UUID.class);
            assertThat(token).as("memory claimToken equals stored claim_token id=" + claimedId(c))
                    .isEqualTo(stored);
        }

        Map<String, Object> parked = row(exhaustedId);
        assertThat(parked.get("status")).isEqualTo("NEEDS_MANUAL_REPLAY");
        assertThat(parked.get("claim_token")).isNull();
        assertThat(parked.get("claim_expires_at")).isNull();
        assertThat(parked.get("last_error")).isEqualTo("claim expired after the last automatic attempt");
        assertThat(((Number) parked.get("attempts")).intValue()).isEqualTo(MAX_ATTEMPTS);

        assertThat(((Number) row(pendingId).get("attempts")).intValue()).isEqualTo(1);
        assertThat(((Number) row(pending2Id).get("attempts")).intValue()).isEqualTo(1);
        assertThat(((Number) row(retryableId).get("attempts")).intValue()).isEqualTo(3);
        assertThat(((Number) row(retryable2Id).get("attempts")).intValue()).isEqualTo(2);

        for (long id : List.of(pendingId, retryableId, pending2Id, retryable2Id)) {
            Instant lastClaimed = instantCol(id, "last_claimed_at");
            Instant expires = instantCol(id, "claim_expires_at");
            assertThat(lastClaimed).isEqualTo(claimNow);
            assertThat(expires).isEqualTo(claimNow.plusSeconds(60));
            assertThat(row(id).get("status")).isEqualTo("CLAIMED");
            assertThat(row(id).get("claim_token")).isNotNull();
        }

        Map<String, Object> beyond = row(beyondId);
        assertThat(beyond.get("status")).isEqualTo("PENDING");
        assertThat(((Number) beyond.get("attempts")).intValue()).isEqualTo(0);
        assertThat(beyond.get("claim_token")).isNull();

        Map<String, Object> afterFuture = fullRow(futurePendingId);
        Map<String, Object> afterUnexpired = fullRow(unexpiredClaimedId);
        assertThat(afterFuture).as("not-yet-due PENDING unchanged").isEqualTo(beforeFuture);
        assertThat(afterUnexpired).as("unexpired CLAIMED unchanged").isEqualTo(beforeUnexpired);
        assertThat(afterFuture.get("status")).isEqualTo("PENDING");
        assertThat(afterUnexpired.get("status")).isEqualTo("CLAIMED");
        assertThat(claimedIds).doesNotContain(futurePendingId, unexpiredClaimedId);
    }

    @Test
    @Order(4)
    void concurrentWorkersNeverDoubleClaimAndCoverAll() throws Exception {
        Instant now = env.clock.instant();
        int total = 20;
        List<Long> allIds = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            allIds.add(insertPending("CONC-" + i, 0, now.minusSeconds(1)));
        }

        int workers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        ConcurrentHashMap<Long, AtomicInteger> claimCounts = new ConcurrentHashMap<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            futures.add(pool.submit(() -> {
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("start timeout");
                }
                OutboxRelay relay = env.bean(OutboxRelay.class);
                for (int round = 0; round < 10; round++) {
                    List<?> batch = invokeClaim(relay);
                    for (Object row : batch) {
                        long id = claimedId(row);
                        claimCounts.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
                    }
                    if (batch.isEmpty()) {
                        break;
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(claimCounts).hasSize(total);
        for (Long id : allIds) {
            assertThat(claimCounts.get(id).get()).as("id=" + id).isEqualTo(1);
        }
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status = 'CLAIMED'"))
                .isEqualTo(total);
        assertThat(env.db.count("SELECT COUNT(DISTINCT claim_token) FROM outbox_event")).isEqualTo(total);
    }

    @Test
    @Order(5)
    void parkThenSetClaimFailureRollsBackEntirely() throws Exception {
        Instant now = env.clock.instant();
        long exhaustedId = insertClaimed("RB-EXH", MAX_ATTEMPTS, now.minusSeconds(30));
        long pendingId = insertPending("RB-PEND", 0, now.minusSeconds(1));
        Map<String, Object> beforeExh = fullRow(exhaustedId);
        Map<String, Object> beforePend = fullRow(pendingId);

        env.db.owner().execute(
                """
                CREATE OR REPLACE FUNCTION phase2a_abort_on_set_claim() RETURNS trigger AS $$
                DECLARE
                  parked_status text;
                BEGIN
                  IF NEW.status = 'CLAIMED' THEN
                    SELECT status INTO parked_status
                      FROM outbox_event
                     WHERE business_id = 'RB-EXH';
                    IF parked_status IS DISTINCT FROM 'NEEDS_MANUAL_REPLAY' THEN
                      RAISE EXCEPTION 'phase2a-test: park was not visible before set-claim abort, status=%',
                        parked_status;
                    END IF;
                    RAISE EXCEPTION 'phase2a-test: abort set-claim after park write';
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """);
        env.db.owner().execute(
                """
                CREATE TRIGGER phase2a_abort_claim
                  AFTER UPDATE OF status ON outbox_event
                  FOR EACH ROW
                  WHEN (NEW.status = 'CLAIMED')
                  EXECUTE FUNCTION phase2a_abort_on_set_claim()
                """);

        assertThatThrownBy(this::invokeClaim)
                .isInstanceOf(Exception.class)
                .hasStackTraceContaining("phase2a-test: abort set-claim after park write");

        Map<String, Object> afterExh = fullRow(exhaustedId);
        Map<String, Object> afterPend = fullRow(pendingId);
        assertThat(afterExh).as("exhausted row full snapshot restored").isEqualTo(beforeExh);
        assertThat(afterPend).as("pending row full snapshot restored").isEqualTo(beforePend);
        for (String column : List.of(
                "status", "attempts", "claim_token", "claim_expires_at", "last_error",
                "last_claimed_at", "next_attempt_at", "event_id", "event_type", "business_id",
                "wallet_id", "payload", "created_at", "sent_at", "id")) {
            assertThat(afterExh.get(column)).as("exhausted " + column).isEqualTo(beforeExh.get(column));
            assertThat(afterPend.get(column)).as("pending " + column).isEqualTo(beforePend.get(column));
        }
    }

    @Test
    @Order(6)
    void expiredLeaseTakeoverRejectsStaleWritebackViaRealPath() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        var created = env.api.topup(CLIENT, "key-" + UUID.randomUUID(), wallet, 1_000, channel);
        assertThat(created.status()).isEqualTo(201);
        String ref = created.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");

        assertThat(env.db.row(
                "SELECT status FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                ref).get("status")).isEqualTo("PENDING");

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            env.faults().armBlock(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
            Future<List<Outcome>> workerA = pool.submit(() -> env.bean(OutboxRelay.class).runOnce());
            assertThat(env.faults().awaitReached(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT, 20_000))
                    .isTrue();
            Object tokenA = env.db.row(
                    "SELECT claim_token FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                    ref).get("claim_token");
            assertThat(tokenA).isNotNull();

            env.clock.advance(Duration.ofSeconds(61));
            env.faults().armBlock(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH);
            Future<List<Outcome>> workerB = pool.submit(() -> env.bean(OutboxRelay.class).runOnce());
            assertThat(env.faults().awaitReached(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH, 20_000))
                    .isTrue();
            Map<String, Object> underB = env.db.row(
                    "SELECT status, attempts, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref);
            Object tokenB = underB.get("claim_token");
            assertThat(tokenB).isNotNull().isNotEqualTo(tokenA);
            assertThat(underB.get("status")).isEqualTo("CLAIMED");
            assertThat(((Number) underB.get("attempts")).intValue()).isEqualTo(2);

            env.faults().release(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
            List<Outcome> a = workerA.get(30, TimeUnit.SECONDS);
            assertThat(a).extracting(Outcome::result).containsExactly(Result.CLAIM_LOST);

            Map<String, Object> afterA = env.db.row(
                    "SELECT status, attempts, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref);
            assertThat(afterA.get("status")).isEqualTo("CLAIMED");
            assertThat(afterA.get("claim_token")).isEqualTo(tokenB);
            assertThat(((Number) afterA.get("attempts")).intValue()).isEqualTo(2);

            env.faults().release(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH);
            List<Outcome> b = workerB.get(30, TimeUnit.SECONDS);
            assertThat(b).extracting(Outcome::result).containsExactly(Result.SENT);
            assertThat(env.db.row(
                    "SELECT status, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref)).containsEntry("status", "SENT").containsEntry("claim_token", null);
        } finally {
            pool.shutdownNow();
        }
    }


    @Test
    @Order(7)
    void skipLockedSkipsRowHeldByIndependentTransaction() throws Exception {
        Instant now = env.clock.instant();
        long lowId = insertPending("LOCK-LOW", 0, now.minusSeconds(1));
        long midId = insertPending("LOCK-MID", 0, now.minusSeconds(1));
        long highId = insertPending("LOCK-HIGH", 0, now.minusSeconds(1));
        assertThat(lowId).isLessThan(midId);
        assertThat(midId).isLessThan(highId);

        Connection holder = DriverManager.getConnection(
                DrillConfig.jdbcUrl(databaseName), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD);
        holder.setAutoCommit(false);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            try (PreparedStatement lock = holder.prepareStatement(
                    "SELECT id FROM outbox_event WHERE id = ? FOR UPDATE")) {
                lock.setLong(1, lowId);
                try (var rs = lock.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getLong(1)).isEqualTo(lowId);
                }
            }

            Future<List<?>> first = pool.submit(() -> invokeClaim());
            List<?> claimedWhileLocked;
            try {
                claimedWhileLocked = first.get(5, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException timeout) {
                holder.rollback();
                first.get(5, TimeUnit.SECONDS);
                throw new AssertionError("claim() blocked on a row locked by an independent transaction", timeout);
            }
            List<Long> firstIds = claimedWhileLocked.stream().map(OutboxPhase2aTests::claimedId).toList();
            assertThat(firstIds).containsExactly(midId, highId);
            assertThat(row(lowId).get("status")).isEqualTo("PENDING");
            assertThat(row(lowId).get("claim_token")).isNull();
            assertThat(((Number) row(lowId).get("attempts")).intValue()).isEqualTo(0);
            assertThat(row(midId).get("status")).isEqualTo("CLAIMED");
            assertThat(row(highId).get("status")).isEqualTo("CLAIMED");

            holder.rollback();

            List<?> reclaimed = invokeClaim();
            List<Long> secondIds = reclaimed.stream().map(OutboxPhase2aTests::claimedId).toList();
            assertThat(secondIds).containsExactly(lowId);
            assertThat(row(lowId).get("status")).isEqualTo("CLAIMED");
            assertThat(row(lowId).get("claim_token")).isNotNull();
            assertThat(((Number) row(lowId).get("attempts")).intValue()).isEqualTo(1);
        } finally {
            try {
                holder.rollback();
            } finally {
                holder.close();
            }
            pool.shutdownNow();
        }
    }

    @Test
    @Order(8)
    void expiredLeaseTakeoverRejectsStaleFailureWritebackViaRealPath() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        var created = env.api.topup(CLIENT, "key-" + UUID.randomUUID(), wallet, 1_000, channel);
        assertThat(created.status()).isEqualTo(201);
        String ref = created.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");

        OutboxRelay relay = env.bean(OutboxRelay.class);
        Field kafkaField = OutboxRelay.class.getDeclaredField("kafka");
        kafkaField.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> realKafka = (KafkaTemplate<String, String>) kafkaField.get(relay);
        ControlledSendFailureKafka failing = new ControlledSendFailureKafka(realKafka.getProducerFactory());
        kafkaField.set(relay, failing);

        ExecutorService pool = Executors.newFixedThreadPool(1);
        try {
            Future<List<Outcome>> workerA = pool.submit(relay::runOnce);
            assertThat(failing.entered.await(20, TimeUnit.SECONDS)).isTrue();
            Map<String, Object> underA = env.db.row(
                    "SELECT status, attempts, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref);
            Object tokenA = underA.get("claim_token");
            assertThat(tokenA).isNotNull();
            assertThat(underA.get("status")).isEqualTo("CLAIMED");

            env.clock.advance(Duration.ofSeconds(61));
            List<?> taken = invokeClaim(relay);
            assertThat(taken).hasSize(1);
            Object tokenB = claimedToken(taken.get(0));
            assertThat(tokenB).isNotNull().isNotEqualTo(tokenA);

            Map<String, Object> underB = fullRowByBusiness(ref);
            assertThat(underB.get("status")).isEqualTo("CLAIMED");
            assertThat(underB.get("claim_token")).isEqualTo(tokenB);
            assertThat(((Number) underB.get("attempts")).intValue()).isEqualTo(2);

            failing.release.countDown();
            List<Outcome> a = workerA.get(30, TimeUnit.SECONDS);
            assertThat(a).extracting(Outcome::result).containsExactly(Result.CLAIM_LOST);
            assertThat(a.get(0).detail()).isEqualTo("failure write-back affected 0 rows");

            Map<String, Object> afterA = fullRowByBusiness(ref);
            for (String column : List.of(
                    "status", "attempts", "claim_token", "claim_expires_at", "last_error", "next_attempt_at")) {
                assertThat(afterA.get(column)).as("worker B " + column).isEqualTo(underB.get(column));
            }
            assertThat(afterA.get("status")).isEqualTo("CLAIMED");
            assertThat(afterA.get("claim_token")).isEqualTo(tokenB);

            kafkaField.set(relay, realKafka);
            Method deliver = OutboxRelay.class.getDeclaredMethod("deliver", taken.get(0).getClass());
            deliver.setAccessible(true);
            Outcome b = (Outcome) deliver.invoke(relay, taken.get(0));
            assertThat(b.result()).isEqualTo(Result.SENT);
            assertThat(env.db.row(
                    "SELECT status, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref)).containsEntry("status", "SENT").containsEntry("claim_token", null);
        } finally {
            failing.release.countDown();
            kafkaField.set(relay, realKafka);
            pool.shutdownNow();
        }
    }

    private List<?> invokeClaim() throws Exception {
        return invokeClaim(env.bean(OutboxRelay.class));
    }

    @SuppressWarnings("unchecked")
    private static List<?> invokeClaim(OutboxRelay relay) throws Exception {
        return (List<?>) claimMethod.invoke(relay);
    }

    private long insertPending(String businessId, int attempts, Instant nextAttemptAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    claim_token, claim_expires_at, attempts, next_attempt_at, created_at)
                VALUES (?, 'PHASE2A_TEST', ?, 1, '{}', 'PENDING', NULL, NULL, ?, ?, ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, attempts, Times.odt(nextAttemptAt), Times.odt(env.clock.instant()));
    }

    private long insertClaimed(String businessId, int attempts, Instant claimExpiresAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    claim_token, claim_expires_at, attempts, next_attempt_at, last_claimed_at, created_at)
                VALUES (?, 'PHASE2A_TEST', ?, 1, '{}', 'CLAIMED', ?, ?, ?, ?, ?, ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, UUID.randomUUID(), Times.odt(claimExpiresAt), attempts,
                Times.odt(env.clock.instant().minusSeconds(120)), Times.odt(claimExpiresAt.minusSeconds(60)),
                Times.odt(env.clock.instant().minusSeconds(120)));
    }


    private Map<String, Object> fullRow(long id) {
        return env.db.row(
                """
                SELECT id, event_id, event_type, business_id, wallet_id, payload, status, claim_token,
                       claim_expires_at, attempts, next_attempt_at, last_error, created_at, sent_at,
                       last_claimed_at
                  FROM outbox_event WHERE id = ?
                """,
                id);
    }

    private Map<String, Object> fullRowByBusiness(String businessId) {
        return env.db.row(
                """
                SELECT id, event_id, event_type, business_id, wallet_id, payload, status, claim_token,
                       claim_expires_at, attempts, next_attempt_at, last_error, created_at, sent_at,
                       last_claimed_at
                  FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'
                """,
                businessId);
    }

    /** Blocks the real send call, then fails it so OutboxRelay takes the failure write-back path. */
    static final class ControlledSendFailureKafka extends KafkaTemplate<String, String> {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        ControlledSendFailureKafka(ProducerFactory<String, String> producerFactory) {
            super(producerFactory);
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
            entered.countDown();
            try {
                if (!release.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("controlled send was not released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                CompletableFuture<SendResult<String, String>> interrupted = new CompletableFuture<>();
                interrupted.completeExceptionally(e);
                return interrupted;
            }
            CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
            failed.completeExceptionally(new IllegalStateException("phase2a controlled kafka send failure"));
            return failed;
        }
    }

    private Map<String, Object> row(long id) {
        return env.db.row(
                "SELECT id, status, attempts, claim_token, claim_expires_at, last_error, last_claimed_at, "
                        + "business_id FROM outbox_event WHERE id = ?",
                id);
    }

    private Instant instantCol(long id, String column) {
        return env.db.owner().query(
                "SELECT " + column + " FROM outbox_event WHERE id = ?",
                (rs, i) -> Times.instant(rs, column),
                id).get(0);
    }

    private static Object invokeAccessor(Object claimed, String name) {
        try {
            Method m = claimed.getClass().getDeclaredMethod(name);
            m.setAccessible(true);
            return m.invoke(claimed);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long claimedId(Object claimed) {
        return (long) invokeAccessor(claimed, "id");
    }

    private static UUID claimedToken(Object claimed) {
        return (UUID) invokeAccessor(claimed, "claimToken");
    }

    private static int claimedAttempt(Object claimed) {
        return (int) invokeAccessor(claimed, "attempt");
    }
}
