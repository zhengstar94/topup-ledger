package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.GlobalLedgerAudit;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Deterministic synchronization-barrier regressions for the two reproduced PostgreSQL deadlock
 * wait cycles: same-wallet concurrent reversals, and first ready-marker import vs rejudge.
 * Real application HTTP only; barriers are held on a third DB session and released in finally.
 */
@Tag("deadlock-regression")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DeadlockRegressionTests {

    private static final String CLIENT = "deadlock-client";
    private static final String OPS = "/api/ops/reconciliation";
    private static final long BARRIER_WAIT_MS = 25_000L;
    private static final long HTTP_JOIN_MS = 45_000L;

    private static DrillEnv env;
    private static String databaseName;
    private static JdbcTemplate adminObs;

    @BeforeAll
    static void start() {
        env = DrillEnv.start(Map.of("ledger.kafka.enabled", true));
        databaseName = env.db.database();
        adminObs = new JdbcTemplate(new DriverManagerDataSource(
                DrillConfig.jdbcUrl(databaseName), DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD));
        System.out.println("DEADLOCK_REGRESSION_DB=" + databaseName);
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
            System.out.println("DEADLOCK_REGRESSION_DB_DROPPED=" + databaseName);
        }
    }

    @Test
    @Order(1)
    void concurrentReversalsSameWalletBarrier() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        Funded t1 = fund(wallet, 1_500);
        Funded t2 = fund(wallet, 1_500);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(3_000L);
        assertThat(env.db.count("SELECT COUNT(*) FROM reversal_order")).isEqualTo(0);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        Connection barrier = null;
        int barrierPid = -1;
        Future<Resp> f1 = null;
        Future<Resp> f2 = null;
        boolean bothWaiting = false;
        String earlyFail = null;
        try {
            barrier = openAppConnection();
            barrier.setAutoCommit(false);
            try (Statement st = barrier.createStatement()) {
                st.execute("SELECT * FROM wallet WHERE account_id = " + wallet + " FOR NO KEY UPDATE");
                try (ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
                    rs.next();
                    barrierPid = rs.getInt(1);
                }
            }

            f1 = pool.submit(() -> reverse(t1.topupId));
            f2 = pool.submit(() -> reverse(t2.topupId));

            long deadline = System.nanoTime() + Duration.ofMillis(BARRIER_WAIT_MS).toNanos();
            while (System.nanoTime() < deadline) {
                if (f1.isDone() || f2.isDone()) {
                    earlyFail = describeEarly(f1, f2);
                    System.out.println("DEADLOCK_OBS case1 early_exit_before_barrier_release " + earlyFail);
                    break;
                }
                int waiting = countWalletLockWaiters(barrierPid, wallet);
                if (waiting >= 2) {
                    bothWaiting = true;
                    System.out.println("DEADLOCK_OBS case1 both_waiting_on_wallet_lock barrierPid="
                            + barrierPid + " waiters=" + waiting);
                    dumpActivity("case1-pre-release");
                    break;
                }
                Thread.sleep(50);
            }
            if (!bothWaiting && earlyFail == null) {
                dumpActivity("case1-timeout");
                System.out.println("DEADLOCK_OBS case1 wait_loop_timeout_continue_to_join");
            }
        } finally {
            if (barrier != null) {
                try {
                    barrier.rollback();
                } catch (Exception ignored) {
                }
                try {
                    barrier.close();
                } catch (Exception ignored) {
                }
            }
            pool.shutdown();
        }

        Resp r1 = f1.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
        Resp r2 = f2.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
        System.out.println("DEADLOCK_OBS case1 responses status1=" + r1.status() + " body1=" + summarize(r1)
                + " status2=" + r2.status() + " body2=" + summarize(r2)
                + " bothWaiting=" + bothWaiting
                + " earlyFail=" + (earlyFail == null ? "none" : earlyFail));

        if (!bothWaiting && earlyFail == null && !isDeadlockHttp(r1) && !isDeadlockHttp(r2)) {
            throw new AssertionError("case1 barrier wait timed out without two wallet lock waiters "
                    + "and without deadlock/early completion (not a valid RED signal); r1="
                    + summarize(r1) + " r2=" + summarize(r2));
        }
        assertThat(bothWaiting || earlyFail != null || isDeadlockHttp(r1) || isDeadlockHttp(r2))
                .as("case1 must observe barrier waiters or a deadlock signal").isTrue();
        assertNoDeadlockHttp(r1, r2);
        assertThat(bothWaiting).as("case1 must observe both wallet lock waiters before release").isTrue();
        assertThat(r1.status()).as("r1 %s", r1.raw()).isEqualTo(201);
        assertThat(r2.status()).as("r2 %s", r2.raw()).isEqualTo(201);
        assertThat(r1.body().get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(r2.body().get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(0L);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE type = 'REVERSAL'")).isEqualTo(2);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE type = 'TOPUP'")).isEqualTo(2);

        drainOutbox();
        awaitTrue("reversal outbox SENT", () -> env.db.count(
                "SELECT COUNT(*) FROM outbox_event WHERE event_type = 'TOPUP_REVERSED' AND status = 'SENT'") == 2);
        awaitTrue("reversal events consumed", () -> env.db.count(
                "SELECT COUNT(*) FROM wallet_activity WHERE event_type = 'TOPUP_REVERSED'") == 2);

        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        assertThat(audit.checks().stream().filter(c -> !c.passed()).toList()).as("audit").isEmpty();
        System.out.println("DEADLOCK_OBS case1 PASS balance=0 reversals=2 outboxReversedSent=2 audit="
                + audit.checks().size());
    }

    @Test
    @Order(2)
    void importAndRejudgeAdvisoryBarrier() throws Exception {
        String channel = env.newChannel();
        LocalDate day = env.clock.instant().atOffset(ZoneOffset.UTC).toLocalDate().plusDays(7);
        env.clock.set(day.atTime(10, 0).toInstant(ZoneOffset.UTC));

        long wallet = env.api.createWallet(CLIENT);
        String ref = funded(wallet, channel, 2_000);
        env.simApi.generateSettlement(channel, day, Map.of());
        Resp firstImport = importFile(channel, day);
        assertThat(firstImport.status()).as(firstImport.raw()).isEqualTo(201);
        long batchId = firstImport.body().get("batch").get("batchId").asLong();
        assertThat(firstImport.body().get("batch").get("status").asText()).isEqualTo("ACTIVE");
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM settlement_ready WHERE channel = ? AND settlement_day = ?",
                channel, day)).isEqualTo(0);

        // Revised file with a different hash; channel will report ready=true for the first time.
        Map<String, Object> diffs = new LinkedHashMap<>();
        List<Map<String, Object>> adjustments = new ArrayList<>();
        Map<String, Object> adj = new LinkedHashMap<>();
        adj.put("merchantReference", ref);
        adj.put("amount", 2_100L);
        adj.put("omit", false);
        adj.put("copies", 1);
        adjustments.add(adj);
        diffs.put("adjustments", adjustments);
        diffs.put("extraRecords", List.of());
        env.simApi.generateSettlement(channel, day, diffs);
        env.simApi.settlementReady(channel, day);

        String lockKey = channel + "|" + day;
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Connection barrier = null;
        int barrierPid = -1;
        Future<Resp> fImport = null;
        Future<Resp> fRejudge = null;
        boolean bothWaiting = false;
        String bypass = null;
        try {
            barrier = openReconConnection();
            barrier.setAutoCommit(false);
            try (Statement st = barrier.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(hashtext('" + lockKey.replace("'", "''") + "'))");
                try (ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
                    rs.next();
                    barrierPid = rs.getInt(1);
                }
            }

            fImport = pool.submit(() -> importFile(channel, day));
            fRejudge = pool.submit(() -> rejudge(batchId));

            long deadline = System.nanoTime() + Duration.ofMillis(BARRIER_WAIT_MS).toNanos();
            while (System.nanoTime() < deadline) {
                if (fRejudge.isDone()) {
                    Resp early = fRejudge.get();
                    bypass = "rejudge_completed_while_barrier_held status=" + early.status()
                            + " body=" + summarize(early);
                    System.out.println("DEADLOCK_OBS case2 " + bypass);
                    break;
                }
                if (fImport.isDone()) {
                    Resp early = fImport.get();
                    bypass = "import_completed_while_barrier_held status=" + early.status()
                            + " body=" + summarize(early);
                    System.out.println("DEADLOCK_OBS case2 " + bypass);
                    break;
                }
                int waiting = countAdvisoryWaiters(barrierPid, lockKey);
                if (waiting >= 2) {
                    bothWaiting = true;
                    System.out.println("DEADLOCK_OBS case2 both_waiting_on_advisory barrierPid="
                            + barrierPid + " waiters=" + waiting + " key=" + lockKey);
                    dumpActivity("case2-pre-release");
                    break;
                }
                Thread.sleep(50);
            }
            if (!bothWaiting && bypass == null) {
                dumpActivity("case2-timeout");
                throw new AssertionError("case2 barrier wait timed out without two advisory waiters "
                        + "and without early bypass/completion (not a valid RED signal)");
            }
            if (bypass != null) {
                throw new AssertionError("case2 expected both transactions to wait on advisory lock; " + bypass);
            }
        } finally {
            if (barrier != null) {
                try {
                    barrier.rollback();
                } catch (Exception ignored) {
                }
                try {
                    barrier.close();
                } catch (Exception ignored) {
                }
            }
            pool.shutdown();
        }

        Resp importResp = fImport.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
        Resp rejudgeResp = fRejudge.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
        System.out.println("DEADLOCK_OBS case2 responses importStatus=" + importResp.status()
                + " importBody=" + summarize(importResp)
                + " rejudgeStatus=" + rejudgeResp.status()
                + " rejudgeBody=" + summarize(rejudgeResp)
                + " bothWaiting=" + bothWaiting);

        assertThat(isDeadlockHttp(importResp)).as("import deadlock %s", importResp.raw()).isFalse();
        assertThat(isDeadlockHttp(rejudgeResp)).as("rejudge deadlock %s", rejudgeResp.raw()).isFalse();

        boolean importOk = importResp.status() == 201 || importResp.status() == 200;
        boolean rejudgeOk = rejudgeResp.status() == 200;
        boolean rejudgeSuperseded = rejudgeResp.status() == 409
                && rejudgeResp.raw() != null
                && rejudgeResp.raw().contains("BATCH_SUPERSEDED");
        assertThat(importOk || rejudgeOk || rejudgeSuperseded)
                .as("unexpected outcomes import=%s rejudge=%s", importResp.raw(), rejudgeResp.raw())
                .isTrue();
        assertThat(importOk).as("import must succeed %s", importResp.raw()).isTrue();
        assertThat(rejudgeOk || rejudgeSuperseded)
                .as("rejudge must succeed or BATCH_SUPERSEDED %s", rejudgeResp.raw())
                .isTrue();

        assertThat(env.db.count(
                "SELECT COUNT(*) FROM settlement_ready WHERE channel = ? AND settlement_day = ?",
                channel, day)).isEqualTo(1);
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM recon_batch WHERE channel = ? AND settlement_day = ? AND status = 'ACTIVE'",
                channel, day)).isEqualTo(1);
        long activeId = ((Number) env.db.row(
                "SELECT id FROM recon_batch WHERE channel = ? AND settlement_day = ? AND status = 'ACTIVE'",
                channel, day).get("id")).longValue();
        assertThat(activeId).isNotEqualTo(batchId);

        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        assertThat(audit.checks().stream().filter(c -> !c.passed()).toList()).as("audit").isEmpty();
        System.out.println("DEADLOCK_OBS case2 PASS settlement_ready=1 activeBatch=" + activeId
                + " oldBatch=" + batchId + " rejudgeStatus=" + rejudgeResp.status()
                + " audit=" + audit.checks().size());
    }

    private static Funded fund(long wallet, long amount) {
        String channel = env.newChannel();
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        String ref = r.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        return new Funded(r.body().get("topupId").asLong(), ref, channel);
    }

    private static String funded(long wallet, String channel, long amount) {
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        String ref = r.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        return ref;
    }

    private static Resp reverse(long topupId) {
        return env.api.post(CLIENT, key(), "/api/topups/" + topupId + "/reversals", null);
    }

    private static Resp importFile(String channel, LocalDate day) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("settlementDay", day.toString());
        return env.api.post(CLIENT, null, OPS + "/batches", body);
    }

    private static Resp rejudge(long batchId) {
        return env.api.post(CLIENT, null, OPS + "/batches/" + batchId + "/rejudge", null);
    }

    private static Connection openAppConnection() throws Exception {
        return DriverManager.getConnection(
                DrillConfig.jdbcUrl(databaseName), DrillConfig.APP_USER, DrillConfig.APP_PASSWORD);
    }

    private static Connection openReconConnection() throws Exception {
        return DriverManager.getConnection(
                DrillConfig.jdbcUrl(databaseName), DrillConfig.RECON_USER, DrillConfig.RECON_PASSWORD);
    }

    private static int countWalletLockWaiters(int barrierPid, long wallet) {
        Long n = adminObs.queryForObject(
                """
                SELECT COUNT(*) FROM pg_stat_activity a
                 WHERE a.datname = current_database()
                   AND a.pid <> ?
                   AND a.wait_event_type = 'Lock'
                   AND ? = ANY (pg_blocking_pids(a.pid))
                   AND a.usename = ?
                   AND a.query ILIKE '%FROM wallet%'
                   AND (a.query ILIKE '%FOR UPDATE%' OR a.query ILIKE '%FOR NO KEY UPDATE%')
                """,
                Long.class, barrierPid, barrierPid, DrillConfig.APP_USER);
        return n == null ? 0 : n.intValue();
    }

    private static int countAdvisoryWaiters(int barrierPid, String lockKey) {
        Long n = adminObs.queryForObject(
                """
                SELECT COUNT(*) FROM pg_stat_activity a
                 WHERE a.datname = current_database()
                   AND a.pid <> ?
                   AND a.wait_event_type = 'Lock'
                   AND ? = ANY (pg_blocking_pids(a.pid))
                   AND a.usename = ?
                   AND a.query ILIKE '%pg_advisory_xact_lock%'
                """,
                Long.class, barrierPid, barrierPid, DrillConfig.RECON_USER);
        return n == null ? 0 : n.intValue();
    }

    private static void dumpActivity(String label) {
        List<Map<String, Object>> rows = adminObs.queryForList(
                """
                SELECT pid, usename, state, wait_event_type, wait_event,
                       pg_blocking_pids(pid) AS blockers, left(query, 180) AS query
                  FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                 ORDER BY pid
                """);
        System.out.println("DEADLOCK_OBS activity " + label + " rows=" + rows.size());
        for (Map<String, Object> row : rows) {
            System.out.println("DEADLOCK_OBS activity " + label + " " + row);
        }
        List<Map<String, Object>> locks = adminObs.queryForList(
                """
                SELECT locktype, mode, granted, pid, relation::regclass AS rel
                  FROM pg_locks
                 WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
                    OR locktype = 'advisory'
                 ORDER BY pid, locktype, mode
                """);
        System.out.println("DEADLOCK_OBS locks " + label + " rows=" + locks.size());
        for (Map<String, Object> row : locks) {
            if (!Boolean.TRUE.equals(row.get("granted"))
                    || "advisory".equals(String.valueOf(row.get("locktype")))
                    || String.valueOf(row.get("rel")).contains("wallet")
                    || String.valueOf(row.get("rel")).contains("recon")) {
                System.out.println("DEADLOCK_OBS locks " + label + " " + row);
            }
        }
    }

    private static void drainOutbox() {
        OutboxRelay relay = env.bean(OutboxRelay.class);
        for (int i = 0; i < 40; i++) {
            if (env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status IN ('PENDING','CLAIMED')") == 0) {
                return;
            }
            relay.runOnce();
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static void awaitTrue(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for " + what);
            }
        }
        throw new AssertionError("timeout waiting for " + what);
    }

    private static void assertNoDeadlockHttp(Resp... resps) {
        for (Resp r : resps) {
            assertThat(isDeadlockHttp(r)).as("deadlock/40P01 response %s", r.raw()).isFalse();
            assertThat(r.status()).as("no 500 %s", r.raw()).isNotEqualTo(500);
        }
    }

    private static boolean isDeadlockHttp(Resp r) {
        if (r == null) {
            return false;
        }
        String raw = r.raw() == null ? "" : r.raw();
        String lower = raw.toLowerCase();
        return r.status() == 500 && (lower.contains("deadlock") || lower.contains("40p01")
                || lower.contains("pessimistic") || lower.contains("internal_error"));
    }

    private static String describeEarly(Future<Resp> f1, Future<Resp> f2) throws Exception {
        StringBuilder sb = new StringBuilder();
        if (f1.isDone()) {
            try {
                Resp r = f1.get();
                sb.append("f1 status=").append(r.status()).append(" body=").append(summarize(r));
            } catch (Exception e) {
                sb.append("f1 ex=").append(e);
            }
        }
        if (f2.isDone()) {
            if (sb.length() > 0) {
                sb.append(" | ");
            }
            try {
                Resp r = f2.get();
                sb.append("f2 status=").append(r.status()).append(" body=").append(summarize(r));
            } catch (Exception e) {
                sb.append("f2 ex=").append(e);
            }
        }
        return sb.toString();
    }

    private static String summarize(Resp r) {
        if (r == null) {
            return "null";
        }
        String raw = r.raw() == null ? "" : r.raw();
        raw = raw.replace((char) 10, ' ').replace((char) 13, ' ');
        return raw.length() > 240 ? raw.substring(0, 240) + "..." : raw;
    }

    private static String key() {
        return "dl-" + UUID.randomUUID();
    }

    private record Funded(long topupId, String ref, String channel) {}
}
