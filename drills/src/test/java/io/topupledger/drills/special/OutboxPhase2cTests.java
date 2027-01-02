package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.common.LedgerProperties;
import io.topupledger.common.Times;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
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
import org.apache.kafka.clients.producer.ProducerRecord;
import org.flywaydb.core.Flyway;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

/**
 * Lightweight Phase 2C correctness for outbox_event_active_id_idx and claim predicate.
 * Uses an isolated PostgreSQL database and drops it afterward. Large historical-prefix stress stays
 * outside regular CI.
 */
@Tag("outbox-phase2c")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OutboxPhase2cTests {

    /** Fixed positive expected Surefire case count for CI hard checks. */
    static final int EXPECTED_EXECUTED = 5;

    private static final String CLIENT = "phase2c-client";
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
        System.out.println("OUTBOX_PHASE2C_DB=" + databaseName);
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
            System.out.println("OUTBOX_PHASE2C_DB_DROPPED=" + databaseName);
        }
    }

    @BeforeEach
    void cleanOutboxAndFaults() {
        env.faults().clear();
        env.clock.set(DrillEnv.START);
        env.db.owner().update("DELETE FROM wallet_activity");
        env.db.owner().update("DELETE FROM consumed_event");
        env.db.owner().update("DELETE FROM outbox_event");
        var outbox = env.bean(LedgerProperties.class).outbox();
        if (outbox.batchSize() != BATCH_SIZE) {
            env.setAppProperty("ledger.outbox.batch-size", BATCH_SIZE);
            env.restartApp();
        }
    }

    @Test
    @Order(1)
    void freshDbCreatesActivePartialIndexAndKeepsDueIdx() {
        Map<String, Object> active = indexRow("outbox_event_active_id_idx");
        Map<String, Object> due = indexRow("outbox_event_due_idx");
        assertThat(active).isNotNull();
        assertThat(due).isNotNull();
        assertThat((String) active.get("indexdef")).contains("outbox_event_active_id_idx");
        assertThat((String) active.get("indexdef")).contains("(id)");
        assertThat(statusPredicateMatches((String) active.get("indexdef")))
                .as("active index predicate must match PENDING/CLAIMED: %s", active.get("indexdef"))
                .isTrue();
        assertThat((String) due.get("indexdef")).contains("outbox_event_due_idx");
        assertThat((String) due.get("indexdef")).contains("(status, next_attempt_at)");
        assertThat(flywayVersion()).isEqualTo(7);
    }

    @Test
    @Order(2)
    void upgradeFromV5CreatesActivePartialIndexKeepingDueIdxAndData() {
        String upgradeDb = "phase2c_upg_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(
                DrillConfig.jdbcUrl("postgres"), DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD));
        admin.execute("CREATE DATABASE " + upgradeDb + " OWNER " + DrillConfig.MIGRATOR_USER);
        admin.execute("GRANT CONNECT ON DATABASE " + upgradeDb + " TO " + DrillConfig.APP_USER);
        admin.execute("GRANT CONNECT ON DATABASE " + upgradeDb + " TO " + DrillConfig.RECON_USER);
        try {
            Flyway toV5 = Flyway.configure()
                    .dataSource(DrillConfig.jdbcUrl(upgradeDb), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD)
                    .locations("classpath:db/migration")
                    .placeholders(Map.of(
                            "appRole", DrillConfig.APP_USER,
                            "reconRole", DrillConfig.RECON_USER))
                    .target("5")
                    .load();
            var v5 = toV5.migrate();
            assertThat(v5.migrationsExecuted).isGreaterThan(0);

            JdbcTemplate owner = new JdbcTemplate(new DriverManagerDataSource(
                    DrillConfig.jdbcUrl(upgradeDb), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD));
            assertThat(owner.queryForObject(
                    "SELECT COUNT(*) FROM pg_indexes WHERE tablename = 'outbox_event' AND indexname = 'outbox_event_active_id_idx'",
                    Integer.class)).isZero();
            assertThat(owner.queryForObject(
                    "SELECT COUNT(*) FROM pg_indexes WHERE tablename = 'outbox_event' AND indexname = 'outbox_event_due_idx'",
                    Integer.class)).isEqualTo(1);

            Instant now = Instant.parse("2030-03-10T10:00:00Z");
            Long histId = owner.queryForObject(
                    """
                    INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                        next_attempt_at, created_at, sent_at)
                    VALUES (?, 'PHASE2C_HIST', 'HIST-1', 1, '{}', 'SENT', ?, ?, ?)
                    RETURNING id
                    """,
                    Long.class,
                    UUID.randomUUID(), Times.odt(now.minusSeconds(3600)), Times.odt(now.minusSeconds(3600)),
                    Times.odt(now.minusSeconds(1800)));
            assertThat(histId).isNotNull();

            Flyway toV6 = Flyway.configure()
                    .dataSource(DrillConfig.jdbcUrl(upgradeDb), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD)
                    .locations("classpath:db/migration")
                    .placeholders(Map.of(
                            "appRole", DrillConfig.APP_USER,
                            "reconRole", DrillConfig.RECON_USER))
                    .load();
            var v6 = toV6.migrate();
            // V6 outbox active index + V7 manual-resolution tables.
            assertThat(v6.migrationsExecuted).isEqualTo(2);

            Map<String, Object> active = owner.queryForMap(
                    "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'outbox_event' AND indexname = 'outbox_event_active_id_idx'");
            Map<String, Object> due = owner.queryForMap(
                    "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'outbox_event' AND indexname = 'outbox_event_due_idx'");
            assertThat(statusPredicateMatches((String) active.get("indexdef"))).isTrue();
            assertThat((String) due.get("indexdef")).contains("(status, next_attempt_at)");
            assertThat(owner.queryForObject(
                    "SELECT status FROM outbox_event WHERE id = ?", String.class, histId)).isEqualTo("SENT");
            assertThat(owner.queryForObject(
                    "SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank DESC LIMIT 1",
                    Integer.class)).isEqualTo(7);
        } finally {
            admin.execute("DROP DATABASE IF EXISTS " + upgradeDb + " WITH (FORCE)");
        }
    }

    @Test
    @Order(3)
    void longSentPrefixClaimsDuePendingAndExpiredClaimedInGlobalIdOrderWithinLimit() throws Exception {
        Instant now = env.clock.instant();
        for (int i = 0; i < 30; i++) {
            insertSent("SENT-" + i, now.minusSeconds(3600 - i));
        }
        long duePending = insertPending("DUE-P", 0, now.minusSeconds(1));
        long expiredClaimed = insertClaimed("DUE-C", 1, now.minusSeconds(10));
        long duePending2 = insertPending("DUE-P2", 0, now.minusSeconds(1));
        long beyond = insertPending("BEYOND", 0, now.minusSeconds(1));
        assertThat(duePending).isLessThan(expiredClaimed);
        assertThat(expiredClaimed).isLessThan(duePending2);
        assertThat(duePending2).isLessThan(beyond);

        List<?> claimed = invokeClaim();
        List<Long> ids = claimed.stream().map(OutboxPhase2cTests::claimedId).toList();
        assertThat(ids).containsExactly(duePending, expiredClaimed, duePending2, beyond);
        assertThat(ids).hasSize(4);
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status = 'SENT'")).isEqualTo(30);
        assertThat(row(duePending).get("status")).isEqualTo("CLAIMED");
        assertThat(row(expiredClaimed).get("status")).isEqualTo("CLAIMED");
        assertThat(((Number) row(expiredClaimed).get("attempts")).intValue()).isEqualTo(2);

        env.db.owner().update("DELETE FROM outbox_event");
        for (int i = 0; i < 20; i++) {
            insertSent("S2-" + i, now.minusSeconds(100));
        }
        List<Long> dueIds = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            dueIds.add(insertPending("LIMIT-" + i, 0, now.minusSeconds(1)));
        }
        List<?> limited = invokeClaim();
        List<Long> limitedIds = limited.stream().map(OutboxPhase2cTests::claimedId).toList();
        assertThat(limitedIds).hasSize(BATCH_SIZE);
        assertThat(limitedIds).containsExactlyElementsOf(dueIds.subList(0, BATCH_SIZE));
        for (long id : dueIds.subList(BATCH_SIZE, dueIds.size())) {
            assertThat(row(id).get("status")).isEqualTo("PENDING");
        }
    }

    @Test
    @Order(4)
    void mixedNotDueNeverClaimedAndLaterDueClaimed() throws Exception {
        Instant now = env.clock.instant();
        long futurePending = insertPending("FUTURE", 0, now.plusSeconds(3600));
        long unexpired = insertClaimed("UNEXPIRED", 1, now.plusSeconds(3600));
        long parked = insertParked("PARKED", now.minusSeconds(86400));
        long due1 = insertPending("DUE1", 0, now.minusSeconds(1));
        long expired = insertClaimed("EXPIRED", 2, now.minusSeconds(30));
        long due2 = insertPending("DUE2", 0, now.minusSeconds(1));

        Map<String, Object> beforeFuture = fullRow(futurePending);
        Map<String, Object> beforeUnexpired = fullRow(unexpired);
        Map<String, Object> beforeParked = fullRow(parked);

        List<?> claimed = invokeClaim();
        List<Long> ids = claimed.stream().map(OutboxPhase2cTests::claimedId).toList();
        assertThat(ids).containsExactly(due1, expired, due2);
        assertThat(ids).doesNotContain(futurePending, unexpired, parked);
        assertThat(fullRow(futurePending)).isEqualTo(beforeFuture);
        assertThat(fullRow(unexpired)).isEqualTo(beforeUnexpired);
        assertThat(fullRow(parked)).isEqualTo(beforeParked);
        assertThat(row(parked).get("status")).isEqualTo("NEEDS_MANUAL_REPLAY");
    }

    @Test
    @Order(5)
    void skipLockedAndExpiredLeaseTakeoverRejectsStaleWriteback() throws Exception {
        Instant now = env.clock.instant();
        long lowId = insertPending("LOCK-LOW", 0, now.minusSeconds(1));
        long midId = insertPending("LOCK-MID", 0, now.minusSeconds(1));
        long highId = insertPending("LOCK-HIGH", 0, now.minusSeconds(1));
        assertThat(lowId).isLessThan(midId).isLessThan(highId);

        Connection holder = DriverManager.getConnection(
                DrillConfig.jdbcUrl(databaseName), DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD);
        holder.setAutoCommit(false);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            try (PreparedStatement lock = holder.prepareStatement(
                    "SELECT id FROM outbox_event WHERE id = ? FOR UPDATE")) {
                lock.setLong(1, lowId);
                try (var rs = lock.executeQuery()) {
                    assertThat(rs.next()).isTrue();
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
            assertThat(claimedWhileLocked.stream().map(OutboxPhase2cTests::claimedId).toList())
                    .containsExactly(midId, highId);
            assertThat(row(lowId).get("status")).isEqualTo("PENDING");
            holder.rollback();

            List<?> reclaimed = invokeClaim();
            assertThat(reclaimed.stream().map(OutboxPhase2cTests::claimedId).toList()).containsExactly(lowId);
            assertThat(row(lowId).get("status")).isEqualTo("CLAIMED");
            assertThat(((Number) row(lowId).get("attempts")).intValue()).isEqualTo(1);
        } finally {
            try {
                holder.rollback();
            } finally {
                holder.close();
            }
        }

        env.db.owner().update("DELETE FROM outbox_event");
        env.db.owner().update("DELETE FROM wallet_activity");
        env.db.owner().update("DELETE FROM consumed_event");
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
        try {
            Future<List<Outcome>> workerA = pool.submit(relay::runOnce);
            assertThat(failing.entered.await(20, TimeUnit.SECONDS)).isTrue();
            Map<String, Object> underA = env.db.row(
                    "SELECT status, attempts, claim_token FROM outbox_event WHERE business_id = ? "
                            + "AND event_type = 'TOPUP_SUCCEEDED'",
                    ref);
            Object tokenA = underA.get("claim_token");
            assertThat(tokenA).isNotNull();

            env.clock.advance(Duration.ofSeconds(61));
            List<?> taken = invokeClaim(relay);
            assertThat(taken).hasSize(1);
            Object tokenB = claimedToken(taken.get(0));
            assertThat(tokenB).isNotNull().isNotEqualTo(tokenA);
            assertThat(((Number) rowByBusiness(ref).get("attempts")).intValue()).isEqualTo(2);

            failing.release.countDown();
            List<Outcome> a = workerA.get(30, TimeUnit.SECONDS);
            assertThat(a).extracting(Outcome::result).containsExactly(Result.CLAIM_LOST);
            assertThat(a.get(0).detail()).isEqualTo("failure write-back affected 0 rows");
            assertThat(rowByBusiness(ref).get("claim_token")).isEqualTo(tokenB);

            kafkaField.set(relay, realKafka);
            Method deliver = OutboxRelay.class.getDeclaredMethod("deliver", taken.get(0).getClass());
            deliver.setAccessible(true);
            Outcome b = (Outcome) deliver.invoke(relay, taken.get(0));
            assertThat(b.result()).isEqualTo(Result.SENT);
            assertThat(rowByBusiness(ref)).containsEntry("status", "SENT").containsEntry("claim_token", null);
        } finally {
            failing.release.countDown();
            kafkaField.set(relay, realKafka);
            pool.shutdownNow();
        }
    }

    private static boolean statusPredicateMatches(String indexdef) {
        String n = indexdef.replace(" ", "").toLowerCase();
        boolean anyForm = n.contains("status") && n.contains("pending") && n.contains("claimed")
                && (n.contains("any(") || n.contains("in(") || n.contains("=any"));
        return anyForm && n.contains("where");
    }

    private Map<String, Object> indexRow(String name) {
        List<Map<String, Object>> rows = env.db.owner().queryForList(
                "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'outbox_event' AND indexname = ?",
                name);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private int flywayVersion() {
        return env.db.owner().queryForObject(
                "SELECT version::int FROM flyway_schema_history WHERE success ORDER BY installed_rank DESC LIMIT 1",
                Integer.class);
    }

    private List<?> invokeClaim() throws Exception {
        return invokeClaim(env.bean(OutboxRelay.class));
    }

    @SuppressWarnings("unchecked")
    private static List<?> invokeClaim(OutboxRelay relay) throws Exception {
        return (List<?>) claimMethod.invoke(relay);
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

    private long insertPending(String businessId, int attempts, Instant nextAttemptAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    claim_token, claim_expires_at, attempts, next_attempt_at, created_at)
                VALUES (?, 'PHASE2C_TEST', ?, 1, '{}', 'PENDING', NULL, NULL, ?, ?, ?)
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
                VALUES (?, 'PHASE2C_TEST', ?, 1, '{}', 'CLAIMED', ?, ?, ?, ?, ?, ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, UUID.randomUUID(), Times.odt(claimExpiresAt), attempts,
                Times.odt(env.clock.instant().minusSeconds(120)), Times.odt(claimExpiresAt.minusSeconds(60)),
                Times.odt(env.clock.instant().minusSeconds(120)));
    }

    private long insertSent(String businessId, Instant sentAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    next_attempt_at, created_at, sent_at)
                VALUES (?, 'PHASE2C_TEST', ?, 1, '{}', 'SENT', ?, ?, ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, Times.odt(sentAt.minusSeconds(10)), Times.odt(sentAt.minusSeconds(10)),
                Times.odt(sentAt));
    }

    private long insertParked(String businessId, Instant createdAt) {
        return env.db.owner().queryForObject(
                """
                INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status,
                    next_attempt_at, created_at, last_error, attempts)
                VALUES (?, 'PHASE2C_TEST', ?, 1, '{}', 'NEEDS_MANUAL_REPLAY', ?, ?, 'parked', ?)
                RETURNING id
                """,
                Long.class,
                UUID.randomUUID(), businessId, Times.odt(createdAt), Times.odt(createdAt), MAX_ATTEMPTS);
    }

    private Map<String, Object> row(long id) {
        return env.db.row(
                "SELECT id, status, attempts, claim_token, claim_expires_at, last_error, last_claimed_at, "
                        + "business_id FROM outbox_event WHERE id = ?",
                id);
    }

    private Map<String, Object> rowByBusiness(String businessId) {
        return env.db.row(
                "SELECT id, status, attempts, claim_token, claim_expires_at, last_error "
                        + "FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                businessId);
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
            failed.completeExceptionally(new IllegalStateException("phase2c controlled kafka send failure"));
            return failed;
        }
    }
}
