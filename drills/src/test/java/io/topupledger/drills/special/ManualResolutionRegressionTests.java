package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import io.topupledger.common.FaultPoints;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.GlobalLedgerAudit;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.topup.TopupInquiryJob;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * ADR-4 top-up manual resolution (Maker-Checker) regressions on real PostgreSQL + Kafka + channel-sim.
 * Fixtures produce needs_manual_handling through the real inquiry/resend path (no SQL flag flips).
 */
@Tag("manual-resolution-regression")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ManualResolutionRegressionTests {

    private static final String CLIENT = "manual-res-client";
    private static final String OPS = "/api/ops/topups";
    private static final String MAKER = "maker-alice";
    private static final String CHECKER = "checker-bob";
    private static final String CHECKER2 = "checker-carol";
    private static final Duration UNACKED = Duration.ofSeconds(31);
    private static final long BARRIER_WAIT_MS = 25_000L;
    private static final long HTTP_JOIN_MS = 45_000L;

    private static DrillEnv env;
    private static String originalChannelBaseUrl;

    @BeforeAll
    static void start() {
        env = DrillEnv.start(Map.of("ledger.kafka.enabled", true));
        originalChannelBaseUrl = env.bean(io.topupledger.common.LedgerProperties.class).channel().baseUrl();
        System.out.println("MANUAL_RESOLUTION_REGRESSION_DB=" + env.db.database());
        System.out.println("MANUAL_RESOLUTION_CHANNEL_BASE=" + originalChannelBaseUrl);
    }

    @AfterAll
    static void stop() {
        if (env != null) {
            env.close();
        }
    }

    @Test
    @Order(1)
    void succeededMakerCheckerPostsOnce() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp list = getTodos(null, 50, 0);
        assertThat(list.status()).isEqualTo(200);
        assertThat(list.body().isArray()).isTrue();
        assertThat(list.body().toString()).contains(String.valueOf(todo.topupId));

        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "ticket-1", "channel shows success");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long version = proposed.body().get("version").asLong();
        assertThat(proposed.body().get("status").asText()).isEqualTo("PENDING_APPROVAL");
        assertThat(proposed.body().get("executedDbRole").asText()).isEqualTo("ledger_app");
        assertThat(proposed.body().get("evidenceCompletedAtRaw").asText()).isNotBlank();

        Resp approved = approve(todo.topupId, proposalId, CHECKER, version);
        assertThat(approved.status()).isEqualTo(200);
        assertThat(approved.body().get("status").asText()).isEqualTo("APPROVED");

        assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(todo.amount);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isEqualTo(1);
        drainOutbox();
        awaitTrue("TOPUP_SUCCEEDED SENT", () -> env.db.count(
                "SELECT COUNT(*) FROM outbox_event WHERE event_type = 'TOPUP_SUCCEEDED' AND business_id = ? AND status = 'SENT'",
                todo.ref) == 1);
        awaitTrue("projection consumed", () -> env.db.count(
                "SELECT COUNT(*) FROM wallet_activity WHERE wallet_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                todo.walletId) >= 1);

        Resp detail = getResolutions(todo.topupId);
        assertThat(detail.status()).isEqualTo(200);
        assertThat(detail.body().toString()).contains("PROPOSED").contains("APPROVED");
        assertAudit();
        System.out.println("MANUAL_RES_OBS case_succeeded topupId=" + todo.topupId + " proposalId=" + proposalId);
    }

    @Test
    @Order(2)
    void failedManualNoLedgerNoOutbox() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("FAILED");
        Resp proposed = propose(todo.topupId, MAKER, "FAILED", "ticket-fail", "channel failed");
        assertThat(proposed.status()).isEqualTo(201);
        Resp approved = approve(todo.topupId, proposed.body().get("id").asLong(), CHECKER,
                proposed.body().get("version").asLong());
        assertThat(approved.status()).isEqualTo(200);
        assertThat(orderStatus(todo.topupId)).isEqualTo("FAILED");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE business_id = ?", todo.ref)).isZero();
        assertAudit();
    }

    @Test
    @Order(3)
    void rejectKeepsPendingAndAllowsNewProposal() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "t-rej", "first look");
        assertThat(proposed.status()).isEqualTo(201);
        long id = proposed.body().get("id").asLong();
        long ver = proposed.body().get("version").asLong();
        Resp rejected = reject(todo.topupId, id, CHECKER, ver, "need clearer evidence ref");
        assertThat(rejected.status()).isEqualTo(200);
        assertThat(rejected.body().get("status").asText()).isEqualTo("REJECTED");
        assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isZero();
        Resp again = propose(todo.topupId, MAKER, "SUCCEEDED", "t-rej-2", "second look");
        assertThat(again.status()).isEqualTo(201);
        assertThat(again.body().get("id").asLong()).isNotEqualTo(id);
        assertAudit();
    }

    @Test
    @Order(4)
    void todoListDefaultsPendingAndPaginates() {
        ManualTodo a = prepareManualTodoStillPendingNoChannelOrder();
        ManualTodo b = prepareManualTodoStillPendingNoChannelOrder();
        Resp page = getTodos("PENDING", 1, 0);
        assertThat(page.status()).isEqualTo(200);
        assertThat(page.body().size()).isEqualTo(1);
        Resp page2 = getTodos(null, 1, 1);
        assertThat(page2.status()).isEqualTo(200);
        assertThat(page2.body().size()).isEqualTo(1);
        assertThat(page.body().get(0).get("topupId").asLong())
                .isNotEqualTo(page2.body().get(0).get("topupId").asLong());
        assertThat(page.body().get(0).get("status").asText()).isEqualTo("PENDING");
        assertThat(a.topupId).isPositive();
        assertThat(b.topupId).isPositive();
        assertAudit();
    }

    @Test
    @Order(5)
    void evidenceAndApprovalGates() {
        ManualTodo pendingNoFlag = createPlainPendingWithoutManualFlag();
        Resp notTodo = propose(pendingNoFlag.topupId, MAKER, "SUCCEEDED", "x", "no");
        assertThat(notTodo.status()).isEqualTo(409);
        assertThat(notTodo.code()).isEqualTo("ORDER_NOT_ELIGIBLE");

        ManualTodo dropOnly = prepareManualTodoStillPendingNoChannelOrder();
        Resp inconclusive = propose(dropOnly.topupId, MAKER, "SUCCEEDED", "x", "guess");
        assertThat(inconclusive.status()).isEqualTo(409);
        assertThat(inconclusive.code()).isEqualTo("CHANNEL_EVIDENCE_INCONCLUSIVE");

        ManualTodo ok = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp mismatch = propose(ok.topupId, MAKER, "FAILED", "x", "wrong target");
        assertThat(mismatch.status()).isEqualTo(409);
        assertThat(mismatch.code()).isEqualTo("EVIDENCE_STATUS_MISMATCH");

        Resp proposed = propose(ok.topupId, MAKER, "SUCCEEDED", "g1", "ok");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long ver = proposed.body().get("version").asLong();

        Resp self = approve(ok.topupId, proposalId, MAKER, ver);
        assertThat(self.status()).isEqualTo(403);
        assertThat(self.code()).isEqualTo("SELF_APPROVAL_FORBIDDEN");

        Resp badVer = approve(ok.topupId, proposalId, CHECKER, ver + 9);
        assertThat(badVer.status()).isEqualTo(409);
        assertThat(badVer.code()).isEqualTo("VERSION_CONFLICT");

        ManualTodo other = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp cross = approve(other.topupId, proposalId, CHECKER, ver);
        assertThat(cross.status()).isEqualTo(409);
        assertThat(cross.code()).isEqualTo("PROPOSAL_TOPUP_MISMATCH");

        Resp dup = propose(ok.topupId, MAKER, "SUCCEEDED", "g2", "dup");
        assertThat(dup.status()).isEqualTo(409);
        assertThat(dup.code()).isEqualTo("PENDING_PROPOSAL_EXISTS");

        Resp approved = approve(ok.topupId, proposalId, CHECKER, ver);
        assertThat(approved.status()).isEqualTo(200);
        Resp again = approve(ok.topupId, proposalId, CHECKER2, approved.body().get("version").asLong());
        assertThat(again.status()).isEqualTo(409);
        assertThat(again.code()).isEqualTo("PROPOSAL_NOT_PENDING");
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", ok.ref)).isEqualTo(1);
        assertAudit();
    }

    @Test
    @Order(6)
    void strictEvidenceViaLocalStubServer() throws Exception {
        ManualTodo todo = prepareManualTodoStillPendingNoChannelOrder();
        Map<String, Object> row = env.db.row(
                "SELECT channel, merchant_reference, currency, amount FROM topup_order WHERE id = ?",
                todo.topupId);
        String channel = (String) row.get("channel");
        String ref = (String) row.get("merchant_reference");
        String currency = (String) row.get("currency");
        long amount = ((Number) row.get("amount")).longValue();

        AtomicReference<String> body = new AtomicReference<>("not-json");
        HttpServer stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stub.createContext("/channel/orders/", exchange -> {
            byte[] bytes = body.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        stub.start();
        try {
            env.setAppProperty("ledger.channel.base-url", "http://127.0.0.1:" + stub.getAddress().getPort());
            env.restartApp();

            // Actually send malformed JSON through the real stub (do not overwrite before first propose).
            assertThat(body.get()).isEqualTo("not-json");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "malformed"), 409,
                    "CHANNEL_EVIDENCE_INCONCLUSIVE");
            assertThat(env.db.count("SELECT COUNT(*) FROM topup_manual_resolution WHERE topup_id = ?", todo.topupId))
                    .isZero();
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isZero();
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", todo.ref)).isZero();

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":\"1500.5\",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-1\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "non-int"), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"EUR\",\"channel\":\""
                    + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-1\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "bad ccy"), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"OTHER-REF\""
                    + ",\"channelTxnId\":\"TX-1\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "bad ref"), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":9999999999999999999,\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-1\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "overflow"), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "missing txn"), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");

            // Legitimate todo already linked to a channel txn id; stub returns a contradictory one.
            env.db.app().update("UPDATE topup_order SET channel_txn_id = ? WHERE id = ?", "EXISTING-TXN", todo.topupId);
            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"OTHER-TXN\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "txn conflict"), 409, "EVIDENCE_TXN_ID_CONFLICT");
            assertThat(env.db.count("SELECT COUNT(*) FROM topup_manual_resolution WHERE topup_id = ?", todo.topupId))
                    .isZero();
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isZero();
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", todo.ref)).isZero();
            env.db.app().update("UPDATE topup_order SET channel_txn_id = NULL WHERE id = ?", todo.topupId);

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + (amount + 1) + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-AMT\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(propose(todo.topupId, MAKER, "SUCCEEDED", "stub", "amt"), 409, "EVIDENCE_AMOUNT_MISMATCH");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-OK\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            Resp ok = propose(todo.topupId, MAKER, "SUCCEEDED", "stub-ok", "good");
            assertThat(ok.status()).isEqualTo(201);
            long proposalId = ok.body().get("id").asLong();
            long ver = ok.body().get("version").asLong();

            body.set("{\"state\":\"FAILED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-OK\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(approve(todo.topupId, proposalId, CHECKER, ver), 409, "CHANNEL_EVIDENCE_DRIFT");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-OTHER\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(approve(todo.topupId, proposalId, CHECKER, ver), 409, "CHANNEL_EVIDENCE_DRIFT");

            body.set("{\"state\":\"SUCCEEDED\",\"amount\":" + (amount + 1) + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-OK\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(approve(todo.topupId, proposalId, CHECKER, ver), 409, "CHANNEL_EVIDENCE_DRIFT");
            assertThat(env.db.row("SELECT status FROM topup_manual_resolution WHERE id = ?", proposalId)
                    .get("status")).isEqualTo("PENDING_APPROVAL");

            // Second evidence unavailable: stub returns non-terminal / empty
            body.set("{\"state\":\"PROCESSING\",\"amount\":" + amount + ",\"currency\":\"" + currency
                    + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                    + "\",\"channelTxnId\":\"TX-OK\",\"completedAt\":\"2030-03-10T12:00:00Z\"}");
            assertGate(approve(todo.topupId, proposalId, CHECKER, ver), 409, "CHANNEL_EVIDENCE_INCONCLUSIVE");
            assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isZero();
        } finally {
            stub.stop(0);
            env.setAppProperty("ledger.channel.base-url", originalChannelBaseUrl);
            env.restartApp();
        }
        assertAudit();
    }

    @Test
    @Order(7)
    void nanosecondExactMatchApprovesAndDigitDrift() throws Exception {
        ManualTodo todo = prepareManualTodoStillPendingNoChannelOrder();
        Map<String, Object> row = env.db.row(
                "SELECT channel, merchant_reference, currency, amount FROM topup_order WHERE id = ?",
                todo.topupId);
        String channel = (String) row.get("channel");
        String ref = (String) row.get("merchant_reference");
        String currency = (String) row.get("currency");
        long amount = ((Number) row.get("amount")).longValue();
        final String nano = "2027-01-01T12:00:00.123456789Z";
        final String nanoChanged = "2027-01-01T12:00:00.123456788Z";

        AtomicReference<String> body = new AtomicReference<>();
        HttpServer stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stub.createContext("/channel/orders/", exchange -> {
            byte[] bytes = body.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        stub.start();
        try {
            env.setAppProperty("ledger.channel.base-url", "http://127.0.0.1:" + stub.getAddress().getPort());
            env.restartApp();

            body.set(terminalJson(channel, ref, currency, amount, "TX-NANO-1", nano));
            Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "nano", "exact nanos");
            assertThat(proposed.status()).isEqualTo(201);
            assertThat(proposed.body().get("evidenceCompletedAtRaw").asText()).isEqualTo(nano);
            long proposalId = proposed.body().get("id").asLong();
            long ver = proposed.body().get("version").asLong();

            body.set(terminalJson(channel, ref, currency, amount, "TX-NANO-1", nanoChanged));
            assertGate(approve(todo.topupId, proposalId, CHECKER, ver), 409, "CHANNEL_EVIDENCE_DRIFT");

            body.set(terminalJson(channel, ref, currency, amount, "TX-NANO-1", nano));
            Resp approved = approve(todo.topupId, proposalId, CHECKER, ver);
            assertThat(approved.status()).isEqualTo(200);
            assertThat(approved.body().get("status").asText()).isEqualTo("APPROVED");
            assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
            System.out.println("MANUAL_RES_OBS nano_exact APPROVED raw=" + nano);
        } finally {
            stub.stop(0);
            env.setAppProperty("ledger.channel.base-url", originalChannelBaseUrl);
            env.restartApp();
        }
        assertAudit();
    }

    @Test
    @Order(8)
    void atomicRollbackThenRetryOnce() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "fault", "fault path");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long ver = proposed.body().get("version").asLong();

        assertFullyRolledBackAfterFault(todo, proposalId, ver, FaultPoints.TOPUP_CONFIRM_AFTER_LEDGER_BEFORE_OUTBOX);
        assertFullyRolledBackAfterFault(todo, proposalId, ver, FaultPoints.TOPUP_CONFIRM_BEFORE_COMMIT);
        assertFullyRolledBackAfterFault(todo, proposalId, ver, FaultPoints.MANUAL_RESOLUTION_AFTER_APPROVE_BEFORE_HISTORY);

        env.faults().clear();
        Resp ok = approve(todo.topupId, proposalId, CHECKER, ver);
        assertThat(ok.status()).isEqualTo(200);
        assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(todo.amount);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isEqualTo(1);
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM topup_manual_resolution_history WHERE resolution_id = ? AND action = 'APPROVED'",
                proposalId)).isEqualTo(1);
        assertAudit();
    }

    @Test
    @Order(9)
    void channelConfirmationFirstSupersedesProposal() throws Exception {
        // (a) Real concurrent interleaving behind a topup_order barrier. Either winner is legal.
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "race-ch", "before callback");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long ver = proposed.body().get("version").asLong();

        Connection barrier = DriverManager.getConnection(DrillConfig.jdbcUrl(env.db.database()),
                DrillConfig.APP_USER, DrillConfig.APP_PASSWORD);
        barrier.setAutoCommit(false);
        int barrierPid = backendPid(barrier);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try (Connection observer = openAdminObserver(); Statement bst = barrier.createStatement()) {
            bst.execute("SELECT * FROM topup_order WHERE id = " + todo.topupId + " FOR UPDATE");
            Future<List<String>> cb = pool.submit(() -> env.simApi.callback(todo.channel, todo.ref, 1));
            Future<Resp> ap = pool.submit(() -> approve(todo.topupId, proposalId, CHECKER, ver));
            BarrierWaitSnapshot snap = awaitBarrierWaiters(observer, barrierPid, 2, "channel_first");
            System.out.println("MANUAL_RES_OBS channel_first " + snap);
            assertThat(snap.waiterPids).hasSize(2);
            assertThat(snap.allBlockedByBarrier).isTrue();
            barrier.commit();
            List<String> cbResult = cb.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
            Resp approveResp = ap.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
            assertNoServerOrDeadlock(approveResp);
            assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
            assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(todo.amount);
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref))
                    .isEqualTo(1);
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", todo.ref))
                    .isGreaterThan(0);

            String proposalStatus = (String) env.db.row(
                    "SELECT status FROM topup_manual_resolution WHERE id = ?", proposalId).get("status");
            if ("SUPERSEDED_BY_CHANNEL".equals(proposalStatus)) {
                System.out.println("MANUAL_RES_OBS channel_first_winner=CALLBACK");
                assertThat(cbResult).containsExactly("APPLIED_SUCCEEDED");
                assertThat(env.db.count(
                        "SELECT COUNT(*) FROM topup_manual_resolution_history WHERE resolution_id = ? "
                                + "AND action = 'SUPERSEDED_BY_CHANNEL' AND actor_id = 'SYSTEM'",
                        proposalId)).isEqualTo(1);
                assertThat(approveResp.status()).isEqualTo(409);
            } else if ("APPROVED".equals(proposalStatus)) {
                System.out.println("MANUAL_RES_OBS channel_first_winner=APPROVE");
                assertThat(approveResp.status()).isEqualTo(200);
                assertThat(approveResp.body().get("status").asText()).isEqualTo("APPROVED");
                assertThat(env.db.count(
                        "SELECT COUNT(*) FROM topup_manual_resolution_history WHERE resolution_id = ? "
                                + "AND action = 'APPROVED'",
                        proposalId)).isEqualTo(1);
                assertThat(cbResult).containsExactly("DUPLICATE_NOOP");
            } else {
                throw new AssertionError("unexpected proposal status after race: " + proposalStatus);
            }
        } finally {
            try { barrier.rollback(); } catch (Exception ignored) {}
            barrier.close();
            pool.shutdownNow();
        }

        // (b) Deterministic callback-first path on an independent order/proposal.
        ManualTodo todo2 = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed2 = propose(todo2.topupId, MAKER, "SUCCEEDED", "race-ch-det", "callback first deterministic");
        assertThat(proposed2.status()).isEqualTo(201);
        long proposalId2 = proposed2.body().get("id").asLong();
        long ver2 = proposed2.body().get("version").asLong();
        assertThat(env.simApi.callback(todo2.channel, todo2.ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        assertThat(orderStatus(todo2.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.db.row("SELECT status FROM topup_manual_resolution WHERE id = ?", proposalId2)
                .get("status")).isEqualTo("SUPERSEDED_BY_CHANNEL");
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM topup_manual_resolution_history WHERE resolution_id = ? "
                        + "AND action = 'SUPERSEDED_BY_CHANNEL' AND actor_id = 'SYSTEM'",
                proposalId2)).isEqualTo(1);
        Resp lateApprove = approve(todo2.topupId, proposalId2, CHECKER, ver2);
        assertThat(lateApprove.status()).isEqualTo(409);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo2.ref))
                .isEqualTo(1);
        assertThat(env.api.balance(CLIENT, todo2.walletId)).isEqualTo(todo2.amount);
        System.out.println("MANUAL_RES_OBS channel_first_deterministic proposalId=" + proposalId2
                + " status=SUPERSEDED_BY_CHANNEL approveStatus=" + lateApprove.status());
        assertAudit();
    }

    @Test
    @Order(10)
    void manualFirstLateSameFactNoDoublePostAndConflict() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "race-man", "manual first");
        assertThat(proposed.status()).isEqualTo(201);
        Resp approved = approve(todo.topupId, proposed.body().get("id").asLong(), CHECKER,
                proposed.body().get("version").asLong());
        assertThat(approved.status()).isEqualTo(200);
        assertThat(env.simApi.callback(todo.channel, todo.ref, 1)).containsExactly("DUPLICATE_NOOP");
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isEqualTo(1);

        ManualTodo failed = prepareManualTodoWithChannelTerminal("FAILED");
        Resp p2 = propose(failed.topupId, MAKER, "FAILED", "race-fail", "manual fail");
        assertThat(p2.status()).isEqualTo(201);
        assertThat(approve(failed.topupId, p2.body().get("id").asLong(), CHECKER,
                p2.body().get("version").asLong()).status()).isEqualTo(200);
        List<String> conflict = env.simApi.callback(failed.channel, failed.ref, "SUCCEEDED", failed.amount,
                "TX-LATE", Instant.parse("2030-03-10T13:00:00Z"), 1);
        assertThat(conflict).containsExactly("CONFLICT_RECORDED");
        assertThat(orderStatus(failed.topupId)).isEqualTo("FAILED");
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM exception_record WHERE type = 'CHANNEL_CONFLICT' AND business_id = ?",
                failed.ref)).isEqualTo(1);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", failed.ref)).isZero();
        assertAudit();
    }

    @Test
    @Order(11)
    void dualCheckerOnlyOneSucceeds() throws Exception {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "dual", "dual checker");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long ver = proposed.body().get("version").asLong();

        Connection barrier = DriverManager.getConnection(DrillConfig.jdbcUrl(env.db.database()),
                DrillConfig.APP_USER, DrillConfig.APP_PASSWORD);
        barrier.setAutoCommit(false);
        int barrierPid = backendPid(barrier);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try (Connection observer = openAdminObserver(); Statement bst = barrier.createStatement()) {
            // Lock order matches production: topup_order then proposal.
            bst.execute("SELECT * FROM topup_order WHERE id = " + todo.topupId + " FOR UPDATE");
            Future<Resp> f1 = pool.submit(() -> approve(todo.topupId, proposalId, CHECKER, ver));
            Future<Resp> f2 = pool.submit(() -> approve(todo.topupId, proposalId, CHECKER2, ver));
            BarrierWaitSnapshot snap = awaitBarrierWaiters(observer, barrierPid, 2, "dual_checker");
            System.out.println("MANUAL_RES_OBS dual_checker " + snap);
            assertThat(snap.waiterPids).hasSize(2);
            assertThat(snap.allBlockedByBarrier).isTrue();
            barrier.commit();
            Resp r1 = f1.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
            Resp r2 = f2.get(HTTP_JOIN_MS, TimeUnit.MILLISECONDS);
            assertNoServerOrDeadlock(r1);
            assertNoServerOrDeadlock(r2);
            List<Integer> statuses = List.of(r1.status(), r2.status());
            assertThat(statuses).containsExactlyInAnyOrder(200, 409);
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isEqualTo(1);
            assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", todo.ref)).isGreaterThan(0);
            assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
            assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(todo.amount);
        } finally {
            try { barrier.rollback(); } catch (Exception ignored) {}
            barrier.close();
            pool.shutdownNow();
        }
        assertAudit();
    }

    @Test
    @Order(12)
    void dbPermissionsImmutabilityAndHistoryAppendOnly() {
        ManualTodo todo = prepareManualTodoWithChannelTerminal("SUCCEEDED");
        Resp proposed = propose(todo.topupId, MAKER, "SUCCEEDED", "db", "guards");
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();

        try {
            env.db.recon().update("UPDATE topup_manual_resolution SET reason = reason WHERE id = ?", proposalId);
            throw new AssertionError("recon role should not UPDATE proposals");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            String msg = exceptionText(e);
            assertThat(msg).containsAnyOf("permission", "denied", "42501", "bad sql grammar");
        }

        try {
            env.db.app().update(
                    "UPDATE topup_manual_resolution SET evidence_amount = evidence_amount + 1 WHERE id = ?",
                    proposalId);
            throw new AssertionError("evidence_amount should be immutable");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).contains("immutable");
        }

        Resp approved = approve(todo.topupId, proposalId, CHECKER, proposed.body().get("version").asLong());
        assertThat(approved.status()).isEqualTo(200);

        try {
            env.db.app().update(
                    "UPDATE topup_manual_resolution SET status = 'PENDING_APPROVAL' WHERE id = ?", proposalId);
            throw new AssertionError("terminal proposal cannot reopen");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).contains("terminal");
        }

        try {
            env.db.app().update(
                    "UPDATE topup_manual_resolution_history SET reason = 'x' WHERE resolution_id = ?", proposalId);
            throw new AssertionError("history must reject UPDATE for ledger_app");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).containsAnyOf("permission", "denied", "42501", "bad sql grammar");
        }

        try {
            env.db.owner().update(
                    "UPDATE topup_manual_resolution_history SET reason = 'x' WHERE resolution_id = ?", proposalId);
            throw new AssertionError("history owner UPDATE must be rejected by trigger");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).contains("append-only");
        }

        try {
            env.db.owner().update(
                    "DELETE FROM topup_manual_resolution_history WHERE resolution_id = ?", proposalId);
            throw new AssertionError("history owner DELETE must be rejected by trigger");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).contains("append-only");
        }

        try {
            env.db.owner().execute("TRUNCATE topup_manual_resolution_history");
            throw new AssertionError("TRUNCATE history must be rejected by trigger");
        } catch (AssertionError e) {
            throw e;
        } catch (Exception e) {
            assertThat(exceptionText(e)).contains("append-only");
        }

        assertThat(env.db.row(
                "SELECT executed_db_role FROM topup_manual_resolution WHERE id = ?", proposalId)
                .get("executed_db_role")).isEqualTo("ledger_app");
        assertAudit();
    }

    // ---- helpers ------------------------------------------------------------------------------------

    private record ManualTodo(long topupId, long walletId, long amount, String channel, String ref) {}

    private void assertFullyRolledBackAfterFault(ManualTodo todo, long proposalId, long ver, String faultPoint) {
        Map<String, Object> proposalBefore = env.db.row(
                "SELECT status, version FROM topup_manual_resolution WHERE id = ?", proposalId);
        assertThat(proposalBefore).containsEntry("status", "PENDING_APPROVAL").containsEntry("version", ver);
        List<Map<String, Object>> historyBefore = env.db.rows(
                "SELECT id, action, actor_type, actor_id, resolution_version, target_status, "
                        + "evidence_channel_status, evidence_amount, evidence_channel_txn_id, evidence_ref, "
                        + "reason, result, executed_db_role FROM topup_manual_resolution_history "
                        + "WHERE resolution_id = ? ORDER BY id",
                proposalId);

        env.faults().clear();
        env.faults().armCrash(faultPoint, 1);
        Resp crashed = approve(todo.topupId, proposalId, CHECKER, ver);
        assertThat(crashed.status()).isGreaterThanOrEqualTo(500);
        assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref)).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", todo.ref)).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE business_id = ?", todo.ref)).isZero();

        Map<String, Object> proposalAfter = env.db.row(
                "SELECT status, version FROM topup_manual_resolution WHERE id = ?", proposalId);
        assertThat(proposalAfter).isEqualTo(proposalBefore);
        List<Map<String, Object>> historyAfter = env.db.rows(
                "SELECT id, action, actor_type, actor_id, resolution_version, target_status, "
                        + "evidence_channel_status, evidence_amount, evidence_channel_txn_id, evidence_ref, "
                        + "reason, result, executed_db_role FROM topup_manual_resolution_history "
                        + "WHERE resolution_id = ? ORDER BY id",
                proposalId);
        assertThat(historyAfter).isEqualTo(historyBefore);
        env.faults().clear();
    }

    private ManualTodo prepareManualTodoWithChannelTerminal(String terminal) {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        long amount = 1_500L;
        env.simApi.scenario(channel, List.of("HOLD_BEFORE_PROCESSING"), "DROP_REQUEST", "NORMAL");
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        for (int i = 0; i < 4; i++) {
            inquiryRound(UNACKED);
        }
        awaitTrue("needs_manual_handling", () -> Boolean.TRUE.equals(
                env.db.row("SELECT needs_manual_handling FROM topup_order WHERE id = ?", id)
                        .get("needs_manual_handling")));
        assertThat(orderStatus(id)).isEqualTo("PENDING");
        env.simApi.release(channel);
        awaitTrue("late original accepted", () -> env.simApi.state(channel).get("orders").size() == 1);
        env.simApi.complete(channel, ref, terminal, Instant.parse("2030-03-10T12:00:00Z"));
        assertThat(orderStatus(id)).isEqualTo("PENDING");
        assertThat(Boolean.TRUE.equals(env.db.row(
                "SELECT needs_manual_handling FROM topup_order WHERE id = ?", id).get("needs_manual_handling")))
                .isTrue();
        return new ManualTodo(id, wallet, amount, channel, ref);
    }

    private ManualTodo prepareManualTodoStillPendingNoChannelOrder() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        long amount = 900L;
        env.simApi.scenario(channel, List.of(), "DROP_REQUEST", "NORMAL");
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        for (int i = 0; i < 4; i++) {
            inquiryRound(UNACKED);
        }
        awaitTrue("needs_manual_handling", () -> Boolean.TRUE.equals(
                env.db.row("SELECT needs_manual_handling FROM topup_order WHERE id = ?", id)
                        .get("needs_manual_handling")));
        assertThat(env.simApi.state(channel).get("orders").size()).isZero();
        return new ManualTodo(id, wallet, amount, channel, ref);
    }

    private ManualTodo createPlainPendingWithoutManualFlag() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        env.simApi.scenario(channel, List.of("NORMAL"), "NORMAL", "NORMAL");
        Resp r = env.api.topup(CLIENT, key(), wallet, 100L, channel);
        assertThat(r.status()).isEqualTo(201);
        long id = r.body().get("topupId").asLong();
        assertThat(Boolean.TRUE.equals(env.db.row(
                "SELECT needs_manual_handling FROM topup_order WHERE id = ?", id).get("needs_manual_handling")))
                .isFalse();
        return new ManualTodo(id, wallet, 100L, channel, r.body().get("merchantReference").asText());
    }

    private int inquiryRound(Duration advance) {
        env.clock.advance(advance);
        return env.bean(TopupInquiryJob.class).runOnce();
    }

    private String orderStatus(long topupId) {
        return (String) env.db.row("SELECT status FROM topup_order WHERE id = ?", topupId).get("status");
    }

    private Resp getTodos(String status, int limit, int offset) {
        String q = OPS + "/manual-handling?limit=" + limit + "&offset=" + offset;
        if (status != null) {
            q += "&status=" + status;
        }
        return env.api.get(CLIENT, q);
    }

    private Resp getResolutions(long topupId) {
        return env.api.get(CLIENT, OPS + "/" + topupId + "/manual-resolutions");
    }

    private Resp propose(long topupId, String operator, String targetStatus, String evidenceRef, String reason) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Client-Id", CLIENT);
        headers.put("X-Operator-Id", operator);
        headers.put("Authorization", DrillConfig.opsBearer(operator));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("targetStatus", targetStatus);
        body.put("evidenceRef", evidenceRef);
        body.put("reason", reason);
        return env.api.http().send("POST", OPS + "/" + topupId + "/manual-resolutions", headers, body);
    }

    private Resp approve(long topupId, long proposalId, String operator, long expectedVersion) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Client-Id", CLIENT);
        headers.put("X-Operator-Id", operator);
        headers.put("Authorization", DrillConfig.opsBearer(operator));
        return env.api.http().send("POST",
                OPS + "/" + topupId + "/manual-resolutions/" + proposalId + "/approve",
                headers, Map.of("expectedVersion", expectedVersion));
    }

    private Resp reject(long topupId, long proposalId, String operator, long expectedVersion, String reason) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Client-Id", CLIENT);
        headers.put("X-Operator-Id", operator);
        headers.put("Authorization", DrillConfig.opsBearer(operator));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("expectedVersion", expectedVersion);
        body.put("reason", reason);
        return env.api.http().send("POST",
                OPS + "/" + topupId + "/manual-resolutions/" + proposalId + "/reject",
                headers, body);
    }

    private void drainOutbox() {
        OutboxRelay relay = env.bean(OutboxRelay.class);
        for (int i = 0; i < 20; i++) {
            relay.runOnce();
        }
    }

    private void assertAudit() {
        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        assertThat(audit.checks().stream().filter(c -> !c.passed()).toList()).isEmpty();
        assertThat(audit.checks()).hasSize(28);
    }

    private static void assertGate(Resp resp, int status, String code) {
        assertThat(resp.status()).isEqualTo(status);
        assertThat(resp.code()).isEqualTo(code);
    }

    private static String terminalJson(String channel, String ref, String currency, long amount, String txn,
                                       String completedAt) {
        return "{\"state\":\"SUCCEEDED\",\"amount\":" + amount + ",\"currency\":\"" + currency
                + "\",\"channel\":\"" + channel + "\",\"merchantReference\":\"" + ref
                + "\",\"channelTxnId\":\"" + txn + "\",\"completedAt\":\"" + completedAt + "\"}";
    }

    private static String exceptionText(Throwable e) {
        StringBuilder sb = new StringBuilder(String.valueOf(e.getMessage()).toLowerCase());
        Throwable cause = e.getCause();
        while (cause != null) {
            sb.append(' ').append(String.valueOf(cause.getMessage()).toLowerCase());
            cause = cause.getCause();
        }
        return sb.toString();
    }

    private static Connection openAdminObserver() throws SQLException {
        Connection c = DriverManager.getConnection(DrillConfig.jdbcUrl(env.db.database()),
                DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD);
        c.setReadOnly(true);
        c.setAutoCommit(true);
        return c;
    }

    private static int backendPid(Connection c) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static final class BarrierWaitSnapshot {
        final int barrierPid;
        final List<Integer> waiterPids;
        final Map<Integer, String> waitSqlByPid;
        final Map<Integer, List<Integer>> blockingChainByPid;
        final boolean allBlockedByBarrier;

        BarrierWaitSnapshot(int barrierPid, List<Integer> waiterPids, Map<Integer, String> waitSqlByPid,
                            Map<Integer, List<Integer>> blockingChainByPid, boolean allBlockedByBarrier) {
            this.barrierPid = barrierPid;
            this.waiterPids = waiterPids;
            this.waitSqlByPid = waitSqlByPid;
            this.blockingChainByPid = blockingChainByPid;
            this.allBlockedByBarrier = allBlockedByBarrier;
        }

        @Override
        public String toString() {
            return "barrierPid=" + barrierPid
                    + " waiterPids=" + waiterPids
                    + " waitSql=" + waitSqlByPid
                    + " blockingChains=" + blockingChainByPid
                    + " allBlockedByBarrier=" + allBlockedByBarrier;
        }
    }

    /**
     * Independent ADMIN observer: find lock waiters whose pg_blocking_pids() chain reaches the
     * topup_order barrier PID (directly or indirectly). Does not accept "any lock wait in the DB".
     */
    private static BarrierWaitSnapshot observeBarrierWaiters(Connection observer, int barrierPid)
            throws SQLException {
        Map<Integer, String> waitSql = new LinkedHashMap<>();
        Map<Integer, List<Integer>> directBlockers = new LinkedHashMap<>();
        try (Statement st = observer.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT pid, query, pg_blocking_pids(pid) AS blockers "
                             + "FROM pg_stat_activity "
                             + "WHERE datname = current_database() "
                             + "AND wait_event_type = 'Lock' "
                             + "AND pid <> pg_backend_pid() "
                             + "AND pid <> " + barrierPid + " "
                             + "ORDER BY pid")) {
            while (rs.next()) {
                int pid = rs.getInt("pid");
                waitSql.put(pid, rs.getString("query"));
                java.sql.Array sqlArr = rs.getArray("blockers");
                List<Integer> blockers = new ArrayList<>();
                if (sqlArr != null) {
                    Object raw = sqlArr.getArray();
                    if (raw instanceof int[] ints) {
                        for (int b : ints) {
                            blockers.add(b);
                        }
                    } else if (raw instanceof Integer[] boxed) {
                        for (Integer b : boxed) {
                            if (b != null) {
                                blockers.add(b);
                            }
                        }
                    } else if (raw instanceof Object[] objs) {
                        for (Object o : objs) {
                            if (o instanceof Number n) {
                                blockers.add(n.intValue());
                            }
                        }
                    }
                }
                directBlockers.put(pid, blockers);
            }
        }

        List<Integer> targetWaiters = new ArrayList<>();
        Map<Integer, List<Integer>> chains = new LinkedHashMap<>();
        for (Integer pid : directBlockers.keySet()) {
            List<Integer> chain = blockingChainToBarrier(pid, barrierPid, directBlockers);
            if (chain != null) {
                targetWaiters.add(pid);
                chains.put(pid, chain);
            }
        }
        boolean allBlocked = !targetWaiters.isEmpty()
                && targetWaiters.stream().allMatch(p -> chains.containsKey(p));
        // Keep full lock-wait SQL map for evidence; waiterPids/chains are barrier-filtered only.
        return new BarrierWaitSnapshot(barrierPid, targetWaiters, waitSql, chains, allBlocked);
    }

    /**
     * Walk pg_blocking_pids edges from waiter until the topup_order barrier PID is reached.
     * Returns the blocker chain ending at barrierPid, or null if the barrier is not an ancestor.
     */
    private static List<Integer> blockingChainToBarrier(int waiterPid, int barrierPid,
                                                        Map<Integer, List<Integer>> directBlockers) {
        if (directBlockers.getOrDefault(waiterPid, List.of()).contains(barrierPid)) {
            return List.of(barrierPid);
        }
        ArrayDeque<Integer> q = new ArrayDeque<>();
        Map<Integer, Integer> cameFrom = new LinkedHashMap<>();
        Set<Integer> seen = new HashSet<>();
        q.add(waiterPid);
        seen.add(waiterPid);
        boolean reached = false;
        while (!q.isEmpty()) {
            int cur = q.removeFirst();
            for (Integer b : directBlockers.getOrDefault(cur, List.of())) {
                if (b == null || !seen.add(b)) {
                    continue;
                }
                cameFrom.put(b, cur);
                if (b == barrierPid) {
                    reached = true;
                    q.clear();
                    break;
                }
                q.add(b);
            }
        }
        if (!reached) {
            return null;
        }
        List<Integer> chain = new ArrayList<>();
        Integer cur = barrierPid;
        while (cur != null && cur != waiterPid) {
            chain.add(cur);
            cur = cameFrom.get(cur);
        }
        Collections.reverse(chain);
        return chain;
    }

    private static BarrierWaitSnapshot awaitBarrierWaiters(Connection observer, int barrierPid,
                                                           int expected, String label) {
        long deadline = System.currentTimeMillis() + BARRIER_WAIT_MS;
        AssertionError last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                BarrierWaitSnapshot snap = observeBarrierWaiters(observer, barrierPid);
                if (snap.waiterPids.size() >= expected && snap.allBlockedByBarrier) {
                    // Re-check once more for stability before release.
                    BarrierWaitSnapshot stable = observeBarrierWaiters(observer, barrierPid);
                    if (stable.waiterPids.size() >= expected && stable.allBlockedByBarrier) {
                        return stable;
                    }
                }
                last = new AssertionError(label + " not ready yet: " + snap);
            } catch (SQLException e) {
                last = new AssertionError(label + " observe failed: " + e.getMessage(), e);
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw last != null ? last : new AssertionError("timed out waiting for " + label);
    }

    private static void assertNoServerOrDeadlock(Resp resp) {
        assertThat(resp.status()).isNotEqualTo(500);
        String raw = resp.raw() == null ? "" : resp.raw();
        String code = resp.code() == null ? "" : resp.code();
        assertThat(raw + " " + code).doesNotContain("40P01").doesNotContain("deadlock");
    }

    private static String key() {
        return "mk-" + UUID.randomUUID();
    }

    private static void awaitTrue(String what, BooleanSupplier condition) {
        awaitTrue(what, condition, 20_000L);
    }

    private static void awaitTrue(String what, BooleanSupplier condition, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("timed out waiting for: " + what);
    }
}
